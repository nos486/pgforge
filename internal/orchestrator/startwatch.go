package orchestrator

import (
	"context"
	"fmt"
	"time"

	"github.com/nos486/pgforge/internal/agent"
)

// startLogger is an agent that finds failed starts in the logs of PostgreSQL.
type startLogger interface {
	PostgresStartLog(ctx context.Context) (*agent.StartLog, error)
}

// These are variables so tests can shorten them.
var (
	StartLookEvery  = 10 * time.Second
	StartFailsFor   = time.Minute
	ReplicaFailsFor = 10 * time.Minute // it may miss WAL that is still on its way to the repository
)

// startFailsTimes is how many failed starts are no accident: Patroni tries
// again every ten seconds.
const startFailsTimes = 3

// StartWatch follows the starts of PostgreSQL on one server. A start that
// takes long writes no failure, so it is never cut off.
type StartWatch struct {
	log    startLogger
	node   string
	after  time.Duration
	ev     func(stage, node string, st Status, f string, a ...any)
	begun  time.Time
	looked time.Time
	seen   map[string]bool // nil until the log was read once
	times  int
	last   time.Time // when a new failure showed
	reason string
	shown  string
	final  bool // trying again cannot help
	tail   string
}

// WatchStart is called before the server starts, so that older failures do not
// count. The result is nil, which watches nothing, when the agent cannot do it.
func WatchStart(ctx context.Context, n any, node string, after time.Duration, ev func(stage, node string, st Status, f string, a ...any)) *StartWatch {
	l, ok := n.(startLogger)
	if !ok {
		return nil
	}
	w := &StartWatch{log: l, node: node, after: after, ev: ev, begun: time.Now()}
	w.read(ctx)
	return w
}

func (w *StartWatch) read(ctx context.Context) {
	w.looked = time.Now()
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	l, err := w.log.PostgresStartLog(ctx)
	if err != nil {
		return // an older agent, or a server that is away: the time limit stays
	}
	first := w.seen == nil
	if first {
		w.seen = map[string]bool{}
	}
	w.tail = l.Tail
	for _, f := range l.Failures {
		if w.seen[f.At] {
			continue
		}
		w.seen[f.At] = true
		if !first {
			w.times, w.last, w.reason, w.final = w.times+1, time.Now(), f.Message, f.Final
		}
	}
}

// Look returns an error when PostgreSQL clearly does not start.
func (w *StartWatch) Look(ctx context.Context) error {
	if w == nil || time.Since(w.looked) < StartLookEvery {
		return nil
	}
	w.read(ctx)
	if w.times == 0 {
		return nil
	}
	if w.final {
		return fmt.Errorf("PostgreSQL does not start here: %s", w.reason)
	}
	if w.reason != w.shown {
		w.shown = w.reason
		w.ev("start", w.node, Started, "PostgreSQL did not start and tries again: %s", w.reason)
	}
	// The last failure is new: a start that goes well now is not cut off.
	if t := time.Since(w.begun); w.times >= startFailsTimes && t >= w.after && time.Since(w.last) < 2*StartLookEvery {
		return fmt.Errorf("PostgreSQL does not start: %d starts failed in %s, the last one with: %s", w.times, t.Round(time.Second), w.reason)
	}
	return nil
}

// Said is what the log has to add to a time limit that passed.
func (w *StartWatch) Said() string {
	switch {
	case w == nil:
		return ""
	case w.reason != "":
		return ". The last start failed with: " + w.reason
	case w.tail != "":
		return ". The log ends with:\n" + w.tail
	}
	return ""
}
