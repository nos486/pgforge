package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgfort/internal/ca"
	"github.com/nos486/pgfort/internal/compat"
	"github.com/nos486/pgfort/internal/orchestrator"
	"github.com/nos486/pgfort/internal/spec"
	"github.com/nos486/pgfort/internal/store"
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
		// A maintenance window, so certificates renew without anyone setting one.
		if w := p.Spec.Maintenance.Windows; len(w) != 1 || w[0] != spec.DefaultMaintenanceWindow ||
			!strings.Contains(strings.Join(p.Notes, " "), "maintenance window") {
			t.Errorf("n=%d: window %v", n, w)
		}
	}
}

// A second cluster shares the controller server and keeps its backups there
// in a repository of its own.
func TestProposeBesideAnotherCluster(t *testing.T) {
	shared := func(ports []int, roles ...spec.Role) *SharedController {
		s := &SharedController{Clusters: []string{"main"}, Roles: map[spec.Role]bool{spec.RoleController: true}, BackupPorts: map[int]bool{}}
		for _, r := range roles {
			s.Roles[r] = true
		}
		for _, p := range ports {
			s.BackupPorts[p] = true
		}
		return s
	}
	for n := 1; n <= 9; n++ {
		p, err := Propose(SetupRequest{Name: "third", Servers: setupServers(n), VIP: "10.10.0.100", Shared: shared([]int{8432, 8433}, spec.RoleRepo)})
		if err != nil {
			t.Fatalf("n=%d: %v", n, err)
		}
		if fs := p.Spec.Validate(); spec.Blocked(fs) {
			t.Errorf("n=%d: %v", n, fs)
		}
		onCtl := p.Spec.With(spec.RoleRepo)[0].Has(spec.RoleController)
		if p.Spec.Backup.OwnInstance != onCtl || (p.Spec.Network.Ports.PgBackRest == 8434) != onCtl {
			t.Errorf("n=%d: own instance %v on port %d", n, p.Spec.Backup.OwnInstance, p.Spec.Network.Ports.PgBackRest)
		}
	}
	for name, x := range map[string]struct {
		n    int
		s    *SharedController
		want string
	}{
		"no server for the database": {0, shared(nil), "at least one server"},
		"the vote is taken":          {2, shared(nil, spec.RoleEtcd), "one small server"},
		"their database is there":    {3, shared(nil, spec.RoleDB), "move that database"},
	} {
		if _, err := Propose(SetupRequest{Name: "second", Servers: setupServers(x.n), VIP: "10.10.0.100", Shared: x.s}); err == nil || !strings.Contains(err.Error(), x.want) {
			t.Errorf("%s: %v", name, err)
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
	for name, own := range map[string]bool{"main": false, "second": true} {
		body, _ := json.Marshal(SetupRequest{Name: name, Servers: servers, VIP: "10.10.0.101"})
		resp, out := req(t, "POST", ts.URL+"/api/v1/setup/propose", body, nil)
		if resp.StatusCode != 200 {
			t.Fatalf("%s: %d %v", name, resp.StatusCode, out)
		}
		if out["report"].(map[string]any)["blocked"] == true {
			t.Errorf("%s: blocked: %v", name, out["report"])
		}
		y := out["yaml"].(string)
		if !strings.Contains(y, "- controller\n        - repo") || strings.Contains(y, "own_instance: true") != own || strings.Contains(y, "pgbackrest: 8433") != own {
			t.Errorf("%s: want its own repository: %v\n%s", name, own, y)
		}
	}
}

// A 64 GB server reports less than 64 GB and still gets the 64 GB values.
func TestProposeMeasuredMemory(t *testing.T) {
	servers := setupServers(3)
	for i := range servers[1:] {
		servers[i+1].RAMMB = 63400
	}
	p, err := Propose(SetupRequest{Name: "main", Servers: servers, VIP: "10.10.0.100"})
	if err != nil {
		t.Fatal(err)
	}
	if p.Spec.Parameters["shared_buffers"] != "16GB" || !strings.Contains(strings.Join(p.Notes, " "), "64 GB") {
		t.Fatalf("%s %v", p.Spec.Parameters["shared_buffers"], p.Notes)
	}
	for _, s := range p.Spec.Servers {
		if want := map[bool]int{true: 8192}[s.Has(spec.RoleDB)]; s.ShmMB != want {
			t.Errorf("%s: shm_mb %d, want %d", s.Name, s.ShmMB, want)
		}
	}
	for _, f := range p.Spec.Validate() {
		if f.Severity == spec.Blocker {
			t.Errorf("%+v", f)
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

// Three database servers all carry a load balancer, with and without a backup
// server of their own.
func TestProposeLoadBalancersOnThree(t *testing.T) {
	for _, n := range []int{3, 4} {
		p, err := Propose(SetupRequest{Name: "main", Servers: setupServers(n), VIP: "10.10.0.100"})
		if err != nil {
			t.Fatal(err)
		}
		lb := p.Spec.With(spec.RoleLB)
		if len(lb) != 3 {
			t.Errorf("n=%d: %d load balancers, want 3", n, len(lb))
		}
		for _, s := range lb {
			if !s.Has(spec.RoleDB) || s.Interface != "ens3" {
				t.Errorf("n=%d: load balancer %s: roles %v, interface %q", n, s.Name, s.Roles, s.Interface)
			}
		}
	}

	// A database server in another network cannot take over the shared address.
	for i := 1; i <= 3; i++ {
		servers := setupServers(3)
		servers[i].IP, servers[i].CIDR = "172.20.5.9", "172.20.5.0/24"
		p, err := Propose(SetupRequest{Name: "main", Servers: servers, VIP: "10.10.0.100"})
		if err != nil || len(p.Needs) != 0 {
			t.Fatalf("server %d outside: %v, needs %v", i, err, p.Needs)
		}
		lb := p.Spec.With(spec.RoleLB)
		if len(lb) != 2 || lb[0].IP == servers[i].IP || lb[1].IP == servers[i].IP {
			t.Errorf("server %d outside: load balancers %+v", i, lb)
		}
		if fs := p.Spec.Validate(); spec.Blocked(fs) {
			t.Errorf("server %d outside: %v", i, fs)
		}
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

// The firewall of a new cluster lets SSH and the panel in only from the admin
// networks, so the address the setup is driven from has to be one of them.
func TestProposeKeepsTheOperatorIn(t *testing.T) {
	servers := func() []SetupServer { return setupServers(4) }
	for _, tc := range []struct {
		name  string
		from  string
		admin []string
		want  []string
	}{
		{"inside the servers' network", "10.10.0.1", nil, []string{"10.10.0.0/24"}},
		{"outside: the one address is added", "192.0.2.10", nil, []string{"10.10.0.0/24", "192.0.2.10/32"}},
		{"outside, own network entered", "192.0.2.10", []string{"192.0.2.0/24"}, []string{"10.10.0.0/24", "192.0.2.0/24"}},
		{"another network entered still keeps the address", "192.0.2.10", []string{"198.51.100.0/24"}, []string{"10.10.0.0/24", "198.51.100.0/24", "192.0.2.10/32"}},
		{"unknown address", "", nil, []string{"10.10.0.0/24"}},
	} {
		p, err := Propose(SetupRequest{Name: "c1", Servers: servers(), VIP: "10.10.0.100", From: tc.from, AdminNets: tc.admin})
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got := p.Spec.Network.AdminNets; !slices.Equal(got, tc.want) {
			t.Errorf("%s: admin networks %v, want %v", tc.name, got, tc.want)
		}
	}
}

// An install from an address outside the admin networks is refused before
// anything is stored: its firewall would shut the sender out.
func TestInstallRefusesLockout(t *testing.T) {
	ts, s := newServerWith(t)
	s.Connect = func(*spec.Cluster) (*orchestrator.Conn, error) { return nil, errors.New("not reached") }
	root, err := ca.New("test")
	if err != nil {
		t.Fatal(err)
	}
	s.CA = root
	servers := setupServers(4)
	p, err := Propose(SetupRequest{Name: "c1", Servers: servers, VIP: "10.10.0.100"})
	if err != nil {
		t.Fatal(err)
	}
	text, err := yaml.Marshal(p.Spec)
	if err != nil {
		t.Fatal(err)
	}
	keys := map[string]string{}
	for _, sv := range servers {
		keys[sv.IP] = "SHA256:x"
	}
	body, _ := json.Marshal(installRequest{YAML: string(text), SSH: SetupSSH{User: "root", Password: "x"}, HostKeys: keys})
	req := httptest.NewRequest("POST", "/api/v1/setup/install", bytes.NewReader(body))
	req.RemoteAddr = "192.0.2.10:40000"
	req.Header.Set("Authorization", "Bearer t0ken")
	rec := httptest.NewRecorder()
	ts.Config.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnprocessableEntity || !strings.Contains(rec.Body.String(), "192.0.2.10") {
		t.Fatalf("install from outside the admin networks: %d %s", rec.Code, rec.Body)
	}
	if _, err := s.Store.GetCluster(context.Background(), "c1"); err == nil {
		t.Fatal("the refused cluster was stored")
	}
}

func TestProposeWithAServerInAnotherNetwork(t *testing.T) {
	far := SetupServer{IP: "172.20.5.9", Name: "far", RAMMB: 65536, CPUs: 8, Interface: "eth0", CIDR: "172.20.5.0/24"}
	p, err := Propose(SetupRequest{Name: "main", Servers: append(setupServers(5), far), VIP: "10.10.0.100"})
	if err != nil || len(p.Needs) != 0 || p.Spec.Network.ClusterCIDR != "10.10.0.0/24" {
		t.Fatalf("%v %+v", err, p.Needs)
	}
	if l := p.Spec.OutsideServers(); len(l) != 1 || l[0].Name != "far" {
		t.Fatalf("%+v", l)
	}
	for _, f := range p.Spec.Validate() {
		if f.Severity == spec.Blocker {
			t.Errorf("%s: %s", f.Rule, f.Message)
		}
	}
	if !strings.Contains(strings.Join(p.Notes, " "), "weak network") {
		t.Fatal(p.Notes)
	}
	// The smallest servers get the load balancers, which share one address.
	far.RAMMB = 2048
	if p, err = Propose(SetupRequest{Name: "main", Servers: append(setupServers(5), far), VIP: "10.10.0.100"}); err != nil || !slices.Contains(p.Needs, "cluster_cidr") {
		t.Fatalf("%v %+v", err, p.Needs)
	}
}

// "Add a cluster" with the name of a cluster that was rolled out once must
// not store a fresh proposal over it (final review, D2).
func TestInstallNeverReplacesAnInstalledCluster(t *testing.T) {
	ts, s := newServerWith(t)
	s.Connect = func(*spec.Cluster) (*orchestrator.Conn, error) { return nil, errors.New("not reached") }
	root, err := ca.New("test")
	if err != nil {
		t.Fatal(err)
	}
	s.CA = root
	ctx := context.Background()
	servers := setupServers(4)
	keys := map[string]string{}
	for _, sv := range servers {
		keys[sv.IP] = "SHA256:x"
	}
	propose := func() map[string]any {
		t.Helper()
		body, _ := json.Marshal(SetupRequest{Name: "shop", Servers: servers, VIP: "10.10.0.100"})
		req := httptest.NewRequest("POST", "/api/v1/setup/propose", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer t0ken")
		rec := httptest.NewRecorder()
		ts.Config.Handler.ServeHTTP(rec, req)
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || rec.Code != http.StatusOK {
			t.Fatalf("%d %s", rec.Code, rec.Body)
		}
		return out
	}
	install := func(yamlText string, seen *int) *httptest.ResponseRecorder {
		body, _ := json.Marshal(installRequest{YAML: yamlText, SSH: SetupSSH{User: "root", Password: "x"}, HostKeys: keys, Seen: seen, Small: true})
		req := httptest.NewRequest("POST", "/api/v1/setup/install", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer t0ken")
		rec := httptest.NewRecorder()
		ts.Config.Handler.ServeHTTP(rec, req)
		return rec
	}
	p := propose()
	if p["exists"] != nil {
		t.Fatalf("a new name is reported as taken: %v", p)
	}
	text := p["yaml"].(string)

	// A stored cluster that was never rolled out is an unfinished setup: the
	// review says so, and an install that saw another version is refused.
	if _, err := s.Store.PutCluster(ctx, "shop", text, 0, "admin", "first setup"); err != nil {
		t.Fatal(err)
	}
	if p = propose(); p["exists"] != true || p["installed"] != false || p["version"] != float64(1) {
		t.Fatalf("unfinished setup: %v %v %v", p["exists"], p["installed"], p["version"])
	}
	zero := 0
	if rec := install(text+"\n# changed\n", &zero); rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "changed since") {
		t.Fatalf("install over a version the page did not see: %d %s", rec.Code, rec.Body)
	}

	// After one successful rollout the cluster is in use.
	if err := s.Store.AddApply(ctx, store.Apply{Job: "j1", Cluster: "shop", Version: 1, Kind: "setup", Started: time.Now(), Finished: time.Now(), OK: true}); err != nil {
		t.Fatal(err)
	}
	if p = propose(); p["installed"] != true {
		t.Fatalf("an installed cluster is not reported: %v", p["installed"])
	}
	one := 1
	for _, y := range []string{text, text + "\n# changed\n"} {
		rec := install(y, &one)
		if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "installed and in use") {
			t.Fatalf("install over an installed cluster: %d %s", rec.Code, rec.Body)
		}
	}
	if row, err := s.Store.GetCluster(ctx, "shop"); err != nil || row.Version != 1 || row.Spec != text {
		t.Fatalf("the installed cluster changed: version %d, %v", row.Version, err)
	}
}

// The application networks entered in the setup reach the description, next
// to the servers' own network.
func TestProposeApplicationNetworks(t *testing.T) {
	p, err := Propose(SetupRequest{Name: "c1", Servers: setupServers(4), VIP: "10.10.0.100", ClientNets: []string{" 10.50.0.0/16", "10.50.0.0/16", "10.60.4.0/24"}})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"10.10.0.0/24", "10.50.0.0/16", "10.60.4.0/24"}; !slices.Equal(p.Spec.Network.ClientNets, want) {
		t.Fatalf("client networks %v, want %v", p.Spec.Network.ClientNets, want)
	}
	if p, _ = Propose(SetupRequest{Name: "c1", Servers: setupServers(4), VIP: "10.10.0.100"}); !slices.Equal(p.Spec.Network.ClientNets, []string{"10.10.0.0/24"}) || !strings.Contains(strings.Join(p.Notes, " "), "gives no answer") {
		t.Fatalf("default client networks %v, notes %v", p.Spec.Network.ClientNets, p.Notes)
	}
}

// The setup takes the time zone the person works in; schedules and the
// maintenance window are read in it (final review, D10).
func TestProposeTimezone(t *testing.T) {
	p, err := Propose(SetupRequest{Name: "c1", Servers: setupServers(4), VIP: "10.10.0.100", Timezone: "Asia/Tehran"})
	if err != nil {
		t.Fatal(err)
	}
	if p.Spec.Timezone != "Asia/Tehran" || !strings.Contains(strings.Join(p.Notes, " "), "Times are in Asia/Tehran") {
		t.Fatalf("time zone %q, notes %v", p.Spec.Timezone, p.Notes)
	}
	if p, _ = Propose(SetupRequest{Name: "c1", Servers: setupServers(4), VIP: "10.10.0.100"}); p.Spec.Timezone != "UTC" {
		t.Fatalf("default time zone %q", p.Spec.Timezone)
	}
	if _, err = Propose(SetupRequest{Name: "c1", Servers: setupServers(4), VIP: "10.10.0.100", Timezone: "Mars/Olympus"}); err == nil || !strings.Contains(err.Error(), "Mars/Olympus") {
		t.Fatalf("an unknown time zone: %v", err)
	}
}

// The proposal says where the backups go and how much room is there: the
// place is chosen by memory size, so the disk has to be shown (final review, D4).
func TestProposeSaysTheDiskRoom(t *testing.T) {
	servers := setupServers(6)
	for i := range servers {
		servers[i].DiskFreeGB = 100 + 50*i
	}
	p, err := Propose(SetupRequest{Name: "c1", Servers: servers, VIP: "10.10.0.100"})
	if err != nil {
		t.Fatal(err)
	}
	notes := strings.Join(p.Notes, "\n")
	repo := p.Spec.With(spec.RoleRepo)
	if len(repo) != 1 || !strings.Contains(notes, repo[0].Name+" keeps the backups and has ") || !strings.Contains(notes, "the limit for the database") {
		t.Fatalf("notes:\n%s", notes)
	}
	if got := dfFreeGB("Filesystem 1024-blocks Used Available Capacity Mounted on\n/dev/sda1 515928320 20971520 494956800 5% /\n"); got != 472 {
		t.Fatalf("df: %d GB", got)
	}
	if dfFreeGB("") != 0 || dfFreeGB("df: no such file") != 0 {
		t.Fatal("df output without numbers")
	}
}
