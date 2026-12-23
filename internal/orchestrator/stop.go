package orchestrator

import (
	"context"
	"errors"
	"time"
)

// A person may stop a rollout. It ends between two steps or while it waits,
// never inside a step: a server is left as the last finished step made it.

type stopKey struct{}

// ErrStopped ends a rollout that a person stopped.
var ErrStopped = errors.New("stopped by request")

// WithStop returns a context for a rollout that ends early once stop is closed.
func WithStop(ctx context.Context, stop <-chan struct{}) context.Context {
	return context.WithValue(ctx, stopKey{}, stop)
}

// stopping is closed when the rollout should stop; nil when it cannot.
func stopping(ctx context.Context) <-chan struct{} {
	c, _ := ctx.Value(stopKey{}).(<-chan struct{})
	return c
}

// stopped returns ErrStopped after a request to stop.
func stopped(ctx context.Context) error {
	select {
	case <-stopping(ctx):
		return ErrStopped
	default:
		return nil
	}
}

// pause waits for d. It ends early with an error when the context ends or the
// rollout is stopped.
func pause(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-stopping(ctx):
		return ErrStopped
	case <-time.After(d):
		return nil
	}
}
