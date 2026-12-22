package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/compat"
	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

func setupServers(n int) []SetupServer {
	out := []SetupServer{{IP: "10.10.0.5", Name: "ctl", RAMMB: 8192, CPUs: 4, Interface: "eth0", CIDR: "10.10.0.0/24", Controller: true}}
	for i := 0; i < n; i++ {
		ram := 65536
		if i >= 3 {
			ram = 4096 * (i - 2)
		}
		out = append(out, SetupServer{IP: fmt.Sprintf("10.10.0.%d", 11+i), Name: fmt.Sprintf("Host_%d.example", i), RAMMB: ram, CPUs: 8, Interface: "ens3", CIDR: "10.10.0.0/24"})
	}
	return out
}

// Every size from one server up gives a cluster the validator accepts.
func TestProposeValid(t *testing.T) {
	for n := 0; n <= 9; n++ {
		p, err := Propose(SetupRequest{Name: "main", Servers: setupServers(n), VIP: "10.10.0.100"})
		if err != nil {
			t.Fatalf("n=%d: %v", n, err)
		}
		if len(p.Needs) != 0 {
			t.Errorf("n=%d: needs %v", n, p.Needs)
		}
		for _, f := range p.Spec.Validate() {
			if f.Severity == spec.Blocker {
				t.Errorf("n=%d: blocker %s: %s", n, f.Rule, f.Message)
			}
		}
		if len(p.Spec.Servers) != n+1 {
			t.Errorf("n=%d: %d servers in the spec", n, len(p.Spec.Servers))
		}
		if len(p.Notes) == 0 {
			t.Errorf("n=%d: no notes", n)
		}
	}
}

// A second cluster leaves the controller server to the first one.
func TestProposeBesideAnotherCluster(t *testing.T) {
	for n := 0; n <= 9; n++ {
		p, err := Propose(SetupRequest{Name: "second", Servers: setupServers(n), VIP: "10.10.0.100", ControllerUsedBy: "main"})
		if n < 2 {
			if err == nil || !strings.Contains(err.Error(), "at least two servers") {
				t.Errorf("n=%d: %v", n, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("n=%d: %v", n, err)
		}
		if fs := p.Spec.Validate(); spec.Blocked(fs) {
			t.Errorf("n=%d: %v", n, fs)
		}
		if len(p.Spec.Servers) != n+1 || len(p.Spec.With(spec.RoleRepo)) != 1 || !onlyController(p.Spec.With(spec.RoleController)[0]) {
			t.Errorf("n=%d: %+v", n, p.Spec.Servers)
		}
	}
}

func TestSetupSecondCluster(t *testing.T) {
	ts, s := newServerWith(t)
	first, err := Propose(SetupRequest{Name: "main", Servers: setupServers(3), VIP: "10.10.0.100"})
	if err != nil {
		t.Fatal(err)
	}
	text, _ := yaml.Marshal(first.Spec)
	if _, err := s.Store.PutCluster(context.Background(), "main", string(text), 0, "t", "setup"); err != nil {
		t.Fatal(err)
	}
	servers := setupServers(3)
	for i := range servers[1:] {
		servers[i+1].IP = fmt.Sprintf("10.10.0.%d", 31+i)
	}
	for name, want := range map[string]bool{"main": true, "second": false} { // controller also holds backups
		in := SetupRequest{Name: name, Servers: servers, VIP: "10.10.0.101"}
		body, _ := json.Marshal(in)
		resp, out := req(t, "POST", ts.URL+"/api/v1/setup/propose", body, nil)
		if resp.StatusCode != 200 {
			t.Fatalf("%s: %d %v", name, resp.StatusCode, out)
		}
		if out["report"].(map[string]any)["blocked"] == true {
			t.Errorf("%s: blocked: %v", name, out["report"])
		}
		if got := strings.Contains(out["yaml"].(string), "- controller\n        - repo"); got != want {
			t.Errorf("%s: repository on the controller: %v\n%s", name, got, out["yaml"])
		}
	}
}

func TestProposeLayout(t *testing.T) {
	p, err := Propose(SetupRequest{Name: "main", Servers: setupServers(6), VIP: "10.10.0.100"})
	if err != nil {
		t.Fatal(err)
	}
	c := p.Spec
	if c.Profile != spec.ProfileStandard {
		t.Errorf("profile %s", c.Profile)
	}
	// The three large machines run PostgreSQL; the smallest two balance.
	for _, s := range c.With(spec.RoleDB) {
		if s.RAMMB != 65536 {
			t.Errorf("database on %s with %d MB", s.Name, s.RAMMB)
		}
	}
	for _, s := range c.With(spec.RoleLB) {
		if s.RAMMB > 8192 || s.Interface != "ens3" {
			t.Errorf("load balancer %s: %d MB, interface %q", s.Name, s.RAMMB, s.Interface)
		}
	}
	if len(c.With(spec.RoleRepo)) != 1 || c.With(spec.RoleRepo)[0].Has(spec.RoleController) {
		t.Errorf("repo placement: %+v", c.With(spec.RoleRepo))
	}
	if c.Parameters["shared_buffers"] == "" {
		t.Error("no memory settings proposed")
	}
	if c.Servers[0].Name != "host-0-example" {
		t.Errorf("server name %q", c.Servers[0].Name)
	}
}

func TestProposeNeeds(t *testing.T) {
	if _, err := Propose(SetupRequest{Name: "main", Servers: setupServers(3)[1:]}); err == nil {
		t.Error("no controller server: want an error")
	}
	p, err := Propose(SetupRequest{Name: "main", Servers: setupServers(3)})
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Needs) != 1 || p.Needs[0] != "vip" {
		t.Errorf("needs %v, want vip", p.Needs)
	}
	// One server is a lab and needs no VIP.
	p, _ = Propose(SetupRequest{Name: "lab", Servers: setupServers(0)})
	if len(p.Needs) != 0 || p.Spec.Profile != spec.ProfileLab {
		t.Errorf("lab: needs %v, profile %s", p.Needs, p.Spec.Profile)
	}
}

func TestIfaceOf(t *testing.T) {
	out := "1: lo    inet 127.0.0.1/8 scope host lo\n2: ens3    inet 10.10.0.11/24 brd 10.10.0.255 scope global ens3\n"
	iface, cidr := ifaceOf(out, "10.10.0.11")
	if iface != "ens3" || cidr != "10.10.0.0/24" {
		t.Errorf("got %q %q", iface, cidr)
	}
	if iface, _ := ifaceOf(out, "10.10.0.12"); iface != "" {
		t.Errorf("unknown address matched %q", iface)
	}
}

func TestSetupAPI(t *testing.T) {
	ts, s := newServerWith(t)
	s.SetupDial = func(context.Context, string, SetupSSH, string) (*SetupRemote, error) {
		return nil, errors.New("ssh: handshake failed: ssh: unable to authenticate")
	}
	// A server that refuses the login is reported, not an error of the call.
	body, _ := json.Marshal(map[string]any{"servers": []string{"10.10.0.11", " 10.10.0.11 "}, "ssh": map[string]string{"user": "root", "password": "x"}})
	resp, out := req(t, "POST", ts.URL+"/api/v1/setup/probe", body, nil)
	if resp.StatusCode != 200 {
		t.Fatalf("probe: %d %v", resp.StatusCode, out)
	}
	list := out["servers"].([]any)
	if len(list) != 1 {
		t.Fatalf("duplicate address not merged: %v", list)
	}
	if e := list[0].(map[string]any)["error"].(string); !strings.Contains(e, "refused the login") {
		t.Errorf("hint: %q", e)
	}
	resp, _ = req(t, "POST", ts.URL+"/api/v1/setup/probe", []byte(`{"servers":["example.com"]}`), nil)
	if resp.StatusCode != 400 {
		t.Errorf("host name accepted: %d", resp.StatusCode)
	}

	// Small servers are named in the proposal.
	tiny := setupServers(3)
	tiny[1].RAMMB, tiny[1].CPUs = 2048, 2
	body, _ = json.Marshal(SetupRequest{Name: "main", Servers: tiny, VIP: "10.10.0.100"})
	if _, out = req(t, "POST", ts.URL+"/api/v1/setup/propose", body, nil); len(out["small"].([]any)) != 1 {
		t.Errorf("small: %v", out["small"])
	}

	body, _ = json.Marshal(SetupRequest{Name: "main", Servers: setupServers(3), VIP: "10.10.0.100"})
	resp, out = req(t, "POST", ts.URL+"/api/v1/setup/propose", body, nil)
	if resp.StatusCode != 200 || out["yaml"] == "" || out["report"].(map[string]any)["blocked"] != false {
		t.Fatalf("propose: %d %v", resp.StatusCode, out["report"])
	}
	// Install needs a login and a checked host key for every server.
	text := out["yaml"].(string)
	body, _ = json.Marshal(map[string]any{"yaml": text, "ssh": map[string]string{"user": "root", "password": "x"}})
	resp, out = req(t, "POST", ts.URL+"/api/v1/setup/install", body, nil)
	if resp.StatusCode != 503 && resp.StatusCode != 400 {
		t.Errorf("install without agent connections or host keys: %d %v", resp.StatusCode, out)
	}
}

func newServerWith(t *testing.T) (*httptest.Server, *Server) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cf, err := compat.Load("../../compat.yaml")
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	return ts, s
}
