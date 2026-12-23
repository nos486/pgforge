package controller

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/spec"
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
