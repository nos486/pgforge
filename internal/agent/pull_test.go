package agent

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// slowPull is a docker whose pull takes a while and fails as told.
type slowPull struct {
	mu    sync.Mutex
	pulls int
	has   string
	fail  func(n int) error
	gate  chan struct{}
	ops   *Ops
}

func (x *slowPull) Exec(ctx context.Context, name string, args ...string) (string, error) {
	if args[0] == "image" {
		return x.has, nil
	}
	select {
	case <-x.gate:
	case <-ctx.Done():
		return "", ctx.Err()
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	x.pulls++
	return "", x.fail(x.pulls)
}
func (x *slowPull) ExecInput(ctx context.Context, _ []byte, name string, args ...string) (string, error) {
	return x.Exec(ctx, name, args...)
}

func pullServer(t *testing.T, x *slowPull) (*Client, *httptest.Server) {
	t.Helper()
	old := pullPause
	pullPause = time.Millisecond
	t.Cleanup(func() { pullPause = old })
	x.ops = &Ops{X: x}
	s := &Server{Ops: x.ops, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	h := s.handler()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cert := &x509.Certificate{Subject: pkix.Name{CommonName: ControllerCN}}
		r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{cert}}}
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)
	return &Client{BaseURL: ts.URL, HTTP: ts.Client()}, ts
}

func TestPullSurvivesTheCallAndCutLinks(t *testing.T) {
	x := &slowPull{gate: make(chan struct{}), fail: func(n int) error {
		if n < 3 {
			return errors.New("unexpected EOF")
		}
		return nil
	}}
	c, _ := pullServer(t, x)
	// The caller goes away; the pull stays.
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := c.Pull(ctx, []string{"r:5000/a:1"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("%v", err)
	}
	close(x.gate)
	if err := c.Pull(context.Background(), []string{"r:5000/a:1"}); err != nil {
		t.Fatal(err)
	}
	if x.pulls != 3 {
		t.Fatalf("%d attempts, want 3", x.pulls)
	}
}

func TestPullReportsAFinalAnswer(t *testing.T) {
	x := &slowPull{gate: make(chan struct{}), fail: func(int) error { return errors.New("manifest unknown") }}
	close(x.gate)
	c, _ := pullServer(t, x)
	for n := 1; n <= 2; n++ { // a new call starts again
		if err := c.Pull(context.Background(), []string{"r:5000/a:1"}); err == nil || !strings.Contains(err.Error(), "manifest unknown") || x.pulls != n {
			t.Fatalf("%v, %d pulls", err, x.pulls)
		}
	}
	if err := c.Pull(context.Background(), []string{"-v"}); err == nil {
		t.Fatal("bad reference accepted")
	}
}

func TestPullSkipsAnImageTheServerHas(t *testing.T) {
	d := "@sha256:" + strings.Repeat("a", 64)
	x := &slowPull{has: "r:5000/a" + d + "\n", gate: make(chan struct{}), fail: func(int) error { return nil }}
	close(x.gate)
	c, _ := pullServer(t, x)
	if err := c.Pull(context.Background(), []string{"r:5000/a:1" + d}); err != nil || x.pulls != 0 {
		t.Fatalf("%v, %d pulls", err, x.pulls)
	}
	if err := c.Pull(context.Background(), []string{"r:5000/b:1" + d, "r:5000/a:1"}); err != nil || x.pulls != 2 {
		t.Fatalf("%v, %d pulls", err, x.pulls)
	}
}

func TestPullFromAnOlderAgent(t *testing.T) {
	calls := 0
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/images/pull", func(w http.ResponseWriter, _ *http.Request) {
		calls++
		writeJSON(w, http.StatusOK, map[string]int{"pulled": 1})
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()
	if err := (&Client{BaseURL: ts.URL, HTTP: ts.Client()}).Pull(context.Background(), []string{"a:1"}); err != nil || calls != 1 {
		t.Fatalf("%v %d", err, calls)
	}
}

// A pull that failed when nobody waited for it any more does not stop the
// next job with its old error.
func TestPullStartsAgainAfterAFailureNobodySaw(t *testing.T) {
	full := true
	x := &slowPull{gate: make(chan struct{})}
	x.fail = func(int) error {
		if full {
			return errors.New("no space left on device")
		}
		return nil
	}
	c, _ := pullServer(t, x)
	until := func(want string) {
		for state := ""; state != want; time.Sleep(time.Millisecond) {
			x.ops.pulls.mu.Lock()
			if st := x.ops.pulls.runs["r:5000/a:1"]; st != nil {
				state = st.State
			}
			x.ops.pulls.mu.Unlock()
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	gone := make(chan error)
	go func() { gone <- c.Pull(ctx, []string{"r:5000/a:1"}) }()
	until("running")
	cancel()
	if err := <-gone; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	close(x.gate)
	until("failed")
	x.mu.Lock()
	full = false
	x.mu.Unlock()
	if err := c.Pull(t.Context(), []string{"r:5000/a:1"}); err != nil || x.pulls != 2 {
		t.Fatalf("%v, %d pulls", err, x.pulls)
	}
}
