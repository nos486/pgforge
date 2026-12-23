package agent

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"
)

// slowDocker answers "docker compose up" only when released, and like a real
// command it dies with its context.
type slowDocker struct {
	mu       sync.Mutex
	started  chan struct{}
	release  chan struct{}
	running  int
	most     int
	finished int
}

func (d *slowDocker) Exec(ctx context.Context, name string, args ...string) (string, error) {
	if l := strings.Join(args, " "); !strings.Contains(l, " up ") || strings.Contains(l, "--dry-run") {
		return "", ctx.Err()
	}
	d.mu.Lock()
	d.running++
	d.most = max(d.most, d.running)
	d.mu.Unlock()
	d.started <- struct{}{}
	defer func() { d.mu.Lock(); d.running--; d.mu.Unlock() }()
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-d.release:
	}
	d.mu.Lock()
	d.finished++
	d.mu.Unlock()
	return "", nil
}

func (d *slowDocker) ExecInput(ctx context.Context, _ []byte, name string, args ...string) (string, error) {
	return d.Exec(ctx, name, args...)
}

// A link that is cut while a container is replaced must not leave it stopped,
// and the controller that asks again waits for the first call.
func TestContainerChangeSurvivesACutLink(t *testing.T) {
	d := &slowDocker{started: make(chan struct{}, 2), release: make(chan struct{})}
	o := &Ops{X: d}
	ctx, cut := context.WithCancel(t.Context())
	errs := make(chan error, 2)
	go func() { _, err := o.ComposeUp(ctx, ComposeRequest{Project: "postgres"}); errs <- err }()
	<-d.started
	cut()

	again, stop := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer stop()
	if _, err := o.ComposeUp(again, ComposeRequest{Project: "postgres"}); err == nil {
		t.Fatal("a second call ran next to the first")
	}
	go func() { _, err := o.ComposeUp(t.Context(), ComposeRequest{Project: "postgres"}); errs <- err }()
	go func() { d.release <- struct{}{}; <-d.started; d.release <- struct{}{} }()
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if d.finished != 2 || d.most != 1 {
		t.Fatalf("%d finished, %d at once", d.finished, d.most)
	}
	if len(o.changing) != 0 {
		t.Fatal("the turn was not given back")
	}
}
