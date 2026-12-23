package controller

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// operatorAt makes every request look like it came from one address, as the
// test client is always local.
func operatorAt(ip string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.RemoteAddr = ip + ":40000"
		next.ServeHTTP(w, r)
	})
}

// The check passes only on a connection opened after the ruleset was loaded:
// a connection that was open before proves nothing, because the firewall
// lets established connections through. Over HTTP/2 and HTTP/1.1.
func TestOperatorCheckNeedsANewConnection(t *testing.T) {
	for _, h2 := range []bool{true, false} {
		_, s := newServerWith(t)
		s.OperatorCheck = true
		ts := httptest.NewUnstartedServer(operatorAt("192.0.2.10", s.Handler()))
		ts.EnableHTTP2 = h2
		ts.Config.ConnContext = ConnContext
		ts.StartTLS()
		defer ts.Close()
		c := ts.Client()
		get := func() *http.Response {
			t.Helper()
			res, err := c.Get(ts.URL + "/healthz")
			if err != nil {
				t.Fatal(err)
			}
			io.Copy(io.Discard, res.Body) // read to the end, or the client drops the connection instead of using it again
			res.Body.Close()
			return res
		}
		if res := get(); h2 != (res.ProtoMajor == 2) { // the connection that is open before the ruleset
			t.Fatalf("h2=%v but the answer came over %s", h2, res.Proto)
		}

		done := make(chan error, 1)
		go func() { done <- s.waitOperator(context.Background(), "192.0.2.10", 5*time.Second) }()
		for i := 0; ; i++ { // until the wait is registered
			s.reach.mu.Lock()
			n := len(s.reach.waits)
			s.reach.mu.Unlock()
			if n == 1 {
				break
			}
			if i > 500 {
				t.Fatal("the wait never started")
			}
			time.Sleep(2 * time.Millisecond)
		}
		get() // on the old connection: must not pass, and tells the client to reconnect
		select {
		case err := <-done:
			t.Fatalf("h2=%v: a request on the old connection passed the check: %v", h2, err)
		case <-time.After(100 * time.Millisecond):
		}
		for i := 0; i < 3; i++ { // the browser's next polls
			get()
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("h2=%v: %v", h2, err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("h2=%v: a new connection did not pass the check", h2)
		}
	}
}

func TestOperatorCheckTimesOut(t *testing.T) {
	_, s := newServerWith(t)
	err := s.waitOperator(context.Background(), "192.0.2.10", 30*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "192.0.2.10") || !strings.Contains(err.Error(), "old rules back") {
		t.Fatalf("got %v", err)
	}
}

func TestOperatorConfirmOnlyOnTheControllerServer(t *testing.T) {
	_, s := newServerWith(t)
	if s.operatorConfirm("192.0.2.10") != nil {
		t.Fatal("a check without timed connections")
	}
	s.OperatorCheck = true
	if s.operatorConfirm("") != nil {
		t.Fatal("a check without an address")
	}
	check := s.operatorConfirm("192.0.2.10")
	if err := check(context.Background(), spec.Server{Name: "db1", Roles: []spec.Role{spec.RoleDB}}); err != nil {
		t.Fatalf("a database server waited for the browser: %v", err)
	}
}

// A change that takes the sender's own address out of the admin networks is
// refused; from an address that was never in them, or with a network that
// still holds it, it is stored.
func TestSaveRefusesTakingYourOwnWayIn(t *testing.T) {
	ts, s := newServerWith(t)
	body, err := os.ReadFile("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c, _, err := parseSpec(bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	c.Network.AdminNets = []string{"10.20.0.0/24", "192.0.2.0/24"}
	put := func(from string, nets []string, base int) *httptest.ResponseRecorder {
		t.Helper()
		c.Network.AdminNets = nets
		text, err := yaml.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest("PUT", "/api/v1/clusters/"+c.Name, bytes.NewReader(text))
		req.RemoteAddr = from + ":40000"
		req.Header.Set("Authorization", "Bearer t0ken")
		req.Header.Set("If-Match", strconv.Itoa(base))
		req.Header.Set("X-PGForge-Reason", "test")
		rec := httptest.NewRecorder()
		ts.Config.Handler.ServeHTTP(rec, req)
		return rec
	}
	if rec := put("192.0.2.10", []string{"10.20.0.0/24", "192.0.2.0/24"}, 0); rec.Code != http.StatusOK && rec.Code != http.StatusCreated {
		t.Fatalf("first version: %d %s", rec.Code, rec.Body)
	}
	if rec := put("192.0.2.10", []string{"10.20.0.0/24"}, 1); rec.Code != http.StatusUnprocessableEntity || !strings.Contains(rec.Body.String(), "192.0.2.10") {
		t.Fatalf("taking the sender's network out: %d %s", rec.Code, rec.Body)
	}
	if row, _ := s.Store.GetCluster(context.Background(), c.Name); row.Version != 1 {
		t.Fatalf("the refused change was stored as version %d", row.Version)
	}
	if rec := put("192.0.2.10", []string{"10.20.0.0/24", "192.0.2.10/32"}, 1); rec.Code >= 300 {
		t.Fatalf("narrowing to the sender's address: %d %s", rec.Code, rec.Body)
	}
	if rec := put("10.20.0.7", []string{"10.20.0.0/24"}, 2); rec.Code >= 300 {
		t.Fatalf("removing another network from inside one that stays: %d %s", rec.Code, rec.Body)
	}
}

func TestSameNets(t *testing.T) {
	if !sameNets([]string{"b", "a"}, []string{"a", "b", "a"}) || sameNets([]string{"a"}, []string{"a", "b"}) || !sameNets(nil, []string{}) {
		t.Fatal("sameNets")
	}
}

// The browser check is left out only when the admin networks are the ones of
// the version the servers run. A version that was stored and never rolled
// out, such as a first setup that is run again or a saved change, proves
// nothing (regression review, SF3).
func TestOperatorCheckGoesByTheAppliedVersion(t *testing.T) {
	ts, s := newServerWith(t)
	s.OperatorCheck = true
	ctx := context.Background()
	body, err := os.ReadFile("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	put := func(text []byte, base string) {
		t.Helper()
		if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", text, map[string]string{"If-Match": base, "X-PGForge-Reason": "test"}); resp.StatusCode != 200 {
			t.Fatalf("put: %d %v", resp.StatusCode, out)
		}
	}
	put(body, "0")
	c, _, _, _ := s.storedCluster(ctx, "main")
	if s.confirmedSpec(ctx, "main") != nil {
		t.Fatal("a version that was never rolled out counts as running")
	}
	if s.operatorConfirmFor(ctx, "main", c, "192.0.2.10") == nil {
		t.Fatal("no browser check on a first rollout")
	}
	if err := s.Store.AddApply(ctx, store.Apply{Job: "j1", Cluster: "main", Version: 1, Kind: "apply", Started: time.Now(), Finished: time.Now(), OK: true}); err != nil {
		t.Fatal(err)
	}
	if s.operatorConfirmFor(ctx, "main", c, "192.0.2.10") != nil {
		t.Fatal("a browser check although the admin networks are the ones that run")
	}
	// Version 2 is saved with other admin networks and not rolled out;
	// version 3 has the networks of version 2. Only version 1 runs.
	other := bytes.Replace(body, []byte("admin_nets: [10.20.0.0/24]"), []byte("admin_nets: [10.20.0.0/24, 198.51.100.0/24]"), 1)
	if bytes.Equal(other, body) {
		t.Fatal("the example has no admin_nets list to change")
	}
	put(other, "1")
	put(append(other, '\n'), "2")
	c, _, _, _ = s.storedCluster(ctx, "main")
	if s.operatorConfirmFor(ctx, "main", c, "192.0.2.10") == nil {
		t.Fatal("saved, never rolled out admin networks would be loaded without the browser check")
	}
}

func TestWithGuest(t *testing.T) {
	run := func() *spec.Cluster {
		return &spec.Cluster{Servers: []spec.Server{{Name: "pg1", IP: "10.10.0.11"}, {Name: "pg2", IP: "10.10.0.12"}}}
	}
	if withGuest(nil, spec.Server{Name: "pg3", IP: "10.10.0.13"}) != nil {
		t.Error("nothing runs yet: no ruleset to open")
	}
	if withGuest(run(), spec.Server{Name: "pg2", IP: "10.10.0.12"}) != nil {
		t.Error("a rebuild on the same address changes no ruleset")
	}
	// A rebuild on a new address keeps the old address until the change.
	g := withGuest(run(), spec.Server{Name: "pg2", IP: "10.10.0.99"})
	var ips []string
	for _, sv := range g.Servers {
		ips = append(ips, sv.IP)
	}
	if !slices.Equal(ips, []string{"10.10.0.11", "10.10.0.12", "10.10.0.99"}) {
		t.Errorf("servers let in: %v", ips)
	}
}
