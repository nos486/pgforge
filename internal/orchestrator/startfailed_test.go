package orchestrator

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"
)

type answers struct {
	states []string
	n      int
}

func (a *answers) Get(context.Context, string) (int, []byte, error) {
	s := a.states[min(a.n, len(a.states)-1)]
	a.n++
	if s == "running" {
		return http.StatusOK, nil, nil
	}
	return http.StatusServiceUnavailable, []byte(`{"state": "` + s + `", "role": "replica"}`), nil
}

func TestWaitForStopsWhenPostgresDoesNotStart(t *testing.T) {
	run := func(limit time.Duration, states ...string) error {
		r := &Rollout{Probe: &answers{states: states}, Options: Options{PollInterval: time.Millisecond, StartFailedTimeout: limit}}
		return r.waitFor(context.Background(), 5*time.Second, "https://db1:8008/replica", statusOK)
	}
	err := run(20*time.Millisecond, "starting", "start failed")
	if err == nil || !strings.Contains(err.Error(), "PostgreSQL does not start") {
		t.Fatalf("got %v", err)
	}
	// One failed attempt before a good one is not a failure.
	if err := run(time.Minute, "start failed", "starting", "creating replica", "running"); err != nil {
		t.Fatal(err)
	}
}
