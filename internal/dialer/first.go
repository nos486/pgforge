package dialer

import (
	"context"
	"errors"
	"time"
)

// Stagger is how long a server may take before First asks the next one too: a
// server that is switched off must not hold up the answer of the others.
const Stagger = 400 * time.Millisecond

// First asks n servers that all know the same answer and returns the first
// good one. It asks them in their order, the next one after Stagger or as soon
// as one fails. Without a good answer it returns the last error.
func First[T any](ctx context.Context, n int, ask func(ctx context.Context, i int) (T, error)) (T, error) {
	type answer struct {
		v   T
		err error
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	answers := make(chan answer, n)
	last := errors.New("there is no server to ask")
	next := time.NewTimer(0)
	defer next.Stop()
	for asked, got := 0, 0; got < n; {
		select {
		case <-next.C:
			if asked == n {
				continue
			}
			i := asked
			asked++
			next.Reset(Stagger)
			go func() {
				v, err := ask(ctx, i)
				answers <- answer{v, err}
			}()
		case a := <-answers:
			if a.err == nil {
				return a.v, nil
			}
			got++
			last = a.err
			next.Reset(0)
		}
	}
	var none T
	return none, last
}
