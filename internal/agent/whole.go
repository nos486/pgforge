package agent

import (
	"context"
	"time"
)

// wholeLimit bounds an operation that goes on without the controller. The
// longest one is a stop of PostgreSQL, which writes a last checkpoint.
const wholeLimit = time.Hour

// whole returns a context for an operation that must not end half done: a
// container that was stopped to be replaced has to start again, also when the
// link to the controller is cut or the controller restarts in between.
func whole(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), wholeLimit)
}

// alone waits until no other call changes the containers of a project. A
// controller that lost the answer asks again while the first call still runs,
// and two docker compose commands on one project fail each other. The
// returned function ends the turn.
func (o *Ops) alone(ctx context.Context, project string) (func(), error) {
	for {
		o.mu.Lock()
		busy := o.changing[project]
		if busy == nil {
			if o.changing == nil {
				o.changing = map[string]chan struct{}{}
			}
			done := make(chan struct{})
			o.changing[project] = done
			o.mu.Unlock()
			ended := working("a change of the %s container", project) // an update of the agent waits for it
			return func() {
				ended()
				o.mu.Lock()
				delete(o.changing, project)
				o.mu.Unlock()
				close(done)
			}, nil
		}
		o.mu.Unlock()
		select {
		case <-busy:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}
