package controller

import (
	"context"
	"errors"
	"sync"
	"time"
)

// registryGate keeps the registry's garbage collection and the controller's
// own writes apart: the collection deletes blobs that no manifest names yet,
// which are those of an image that is being written.
type registryGate struct {
	mu      sync.Mutex
	gc      bool
	writers int
}

// gateWait is how often a writer looks whether the collection has ended.
var gateWait = time.Second

// write waits for a running garbage collection to end, and keeps the next one
// from starting until done is called.
func (g *registryGate) write(ctx context.Context) (done func(), err error) {
	for {
		g.mu.Lock()
		if !g.gc {
			g.writers++
			g.mu.Unlock()
			return sync.OnceFunc(func() {
				g.mu.Lock()
				g.writers--
				g.mu.Unlock()
			}), nil
		}
		g.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, errors.New("the registry's garbage collection still runs; try again later")
		case <-time.After(gateWait):
		}
	}
}

// collect starts a garbage collection unless something else uses the registry.
func (g *registryGate) collect() (done func(), err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	switch {
	case g.gc:
		return nil, errors.New("garbage collection already runs")
	case g.writers > 0:
		return nil, errors.New("an image or a package is being written to the registry; run the garbage collection after it")
	}
	g.gc = true
	return func() {
		g.mu.Lock()
		g.gc = false
		g.mu.Unlock()
	}, nil
}

func (g *registryGate) collecting() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.gc
}
