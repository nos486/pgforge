package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/pgcopy"
)

// The brake of a restore into the live cluster. The rows of a large table are
// written at the speed of the local disk, much faster than a link carries the
// WAL to the backup repository and the replicas. While too much of it waits,
// the container with the client programs is frozen: its sessions stay where
// they are, and the server gets no new rows and no next statement.

//
// Every commit on the server waits until the synchronous replica has all WAL
// written before it, also that of the restore, whatever synchronous_commit
// the restore uses. Over a slow link a few seconds of loading stop the
// applications for minutes. So with such a replica the restore runs in short
// slices, which grow only while the replica keeps up.

// brakeEvery is how often the server is asked.
var brakeEvery = 10 * time.Second

// brakeSync is how far the synchronous replica may be behind.
var brakeSync int64 = 64 << 20

const (
	// brakeGrace is what a program needs to start.
	brakeGrace = 2 * time.Second
	// The slices between two looks with a synchronous replica.
	brakeSlice, brakeSliceMax = 200 * time.Millisecond, 2 * time.Second
	// brakeSyncTx is the largest transaction that nothing can hold back.
	brakeSyncTx = 512 << 20
)

// gate holds new programs back while it is closed.
type gate struct {
	mu   sync.Mutex
	ch   chan struct{} // nil while open
	last time.Time     // when the last program started
}

// starting is how long the last program still needs to start.
func (g *gate) starting() time.Duration {
	g.mu.Lock()
	defer g.mu.Unlock()
	return brakeGrace - time.Since(g.last)
}

func (g *gate) close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.ch == nil {
		g.ch = make(chan struct{})
	}
}

func (g *gate) open() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.ch != nil {
		close(g.ch)
		g.ch = nil
	}
}

func (g *gate) wait(ctx context.Context) {
	g.mu.Lock()
	ch := g.ch
	g.mu.Unlock()
	if ch != nil {
		select {
		case <-ch:
		case <-ctx.Done():
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.last = time.Now()
}

// LogicalBrake are the limits of the cluster, when they are not the usual ones.
type LogicalBrake struct {
	// QueueMax is archive-push-queue-max in bytes.
	QueueMax int64 `json:"queue_max,omitempty"`
	// IgnoreSlots are replicas over a weak link, which hold nothing back.
	IgnoreSlots []string `json:"ignore_slots,omitempty"`
}

func (b *LogicalBrake) queueMax() int64 {
	if b != nil && b.QueueMax > 0 {
		return b.QueueMax
	}
	return migrationQueueMax
}

// wal reads what waits on the primary.
func (b *LogicalBrake) wal(ctx context.Context, db pgcopy.DB) (migrationWAL, error) {
	q := migrationWALSQL
	if b != nil && len(b.IgnoreSlots) > 0 {
		var l []string
		for _, s := range b.IgnoreSlots {
			l = append(l, quoteLiteral(s))
		}
		q = strings.Replace(q, "WHERE slot_type = 'physical'", "WHERE slot_type = 'physical' AND slot_name <> ALL (ARRAY["+strings.Join(l, ", ")+"]::text[])", 1)
	}
	var w migrationWAL
	out, err := db.Query(ctx, q+";")
	if err != nil {
		return w, err
	}
	return w, json.Unmarshal([]byte(out), &w)
}

// brake holds the restore back until the returned function is called.
func (o *op) brake(ctx context.Context, b *LogicalBrake) (stop func(), err error) {
	client := o.l.B.own(logicalContainer)
	name := client + "-brake"
	if err := o.runClient(ctx, name); err != nil {
		return nil, err
	}
	db := pgcopy.DB{Tool: o.tool(name), Name: "postgres"}
	w, err := b.wal(ctx, db)
	if err != nil {
		return nil, fmt.Errorf("the WAL that waits on the primary cannot be read: %w", err)
	}
	o.syncReplica = w.SyncReplica
	o.drain = make(chan chan struct{})
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		held := false
		var since time.Time
		set := func(on bool) {
			if on == held {
				return
			}
			if !on {
				if err := o.l.docker(context.Background(), "unpause", client).Run(); err == nil {
					held = false
					o.gate.open()
				}
				return
			}
			// Nothing can start in a frozen container, so new programs wait, and those
			// that were just started get a moment to begin.
			o.gate.close()
			select {
			case <-ctx.Done():
			case <-time.After(o.gate.starting()):
			}
			if err := o.l.docker(context.Background(), "pause", client).Run(); err != nil {
				o.gate.open()
				return
			}
			held = true
		}
		defer func() {
			set(false)
			o.setWaiting("")
		}()
		var total time.Duration
		slice := brakeSlice
		var drained chan struct{} // a chunk waits to be compressed
		for {
			w, err := b.wal(ctx, db)
			why := ""
			if err == nil { // the restore itself tells when the server is down
				if why = w.why(b.queueMax()); why == "" && w.Sync > brakeSync {
					why = fmt.Sprintf("the synchronous replica is %d MB behind, and every commit on this cluster waits for it", w.Sync>>20)
				}
			}
			if drained != nil {
				if err != nil || !w.SyncReplica || w.Sync <= convertSyncLag {
					close(drained)
					drained = nil
				} else if why == "" {
					why = fmt.Sprintf("the synchronous replica is %d MB behind; the next chunk is compressed when it has caught up", w.Sync>>20)
				}
			}
			if ctx.Err() == nil && err == nil {
				if why != "" && !held {
					since = time.Now()
				}
				if why == "" && held {
					total += time.Since(since)
				}
				set(why != "")
				o.setWaiting(why)
			}
			next := brakeEvery
			if err == nil && w.SyncReplica {
				if held || drained != nil {
					slice = brakeSlice
				} else {
					slice = min(2*slice, brakeSliceMax)
				}
				next = min(slice, brakeEvery)
			}
			select {
			case <-ctx.Done():
				if held {
					total += time.Since(since)
				}
				if total > time.Minute {
					o.logf("waited %s for the backup repository or a replica", total.Round(time.Minute))
				}
				return
			case drained = <-o.drain: // one at a time (compressTurn)
			case <-time.After(next):
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}, nil
}

// indexWorkers is how many indexes are built at once: nothing halts one that
// runs, so with a synchronous replica the brake gets to look after each.
func (o *op) indexWorkers(workers int) int {
	if o.syncReplica {
		return 1
	}
	return workers
}

// compressTurn waits until a chunk may be compressed: nothing can hold back
// its WAL once it is on its way, so the synchronous replica catches up first,
// and one chunk goes at a time.
func (o *op) compressTurn(ctx context.Context) (done func(), err error) {
	if !o.syncReplica {
		return func() {}, ctx.Err()
	}
	o.chunk.Lock()
	ch := make(chan struct{})
	select {
	case o.drain <- ch:
		select {
		case <-ch:
		case <-ctx.Done():
		}
	case <-ctx.Done():
	}
	if err := ctx.Err(); err != nil {
		o.chunk.Unlock()
		return nil, err
	}
	return o.chunk.Unlock, nil
}

func (o *op) setWaiting(why string) {
	o.l.mu.Lock()
	defer o.l.mu.Unlock()
	o.run.Waiting = why
}

// overwriteFits refuses to replace so many rows inside a live table that the
// replicas are lost: one transaction writes all of it at once, and nothing can
// hold it back.
func (o *op) overwriteFits(ctx context.Context, b *LogicalBrake, tables []*TableBackup, plan []replacePlan) error {
	w, err := b.wal(ctx, o.db("postgres"))
	if err != nil {
		return err
	}
	limit := b.queueMax() / 2
	if w.Limit > 0 {
		limit = min(limit, w.Limit/2)
	}
	if w.SyncReplica {
		limit = min(limit, brakeSyncTx)
	}
	var big []string
	var sum int64
	for i, t := range tables {
		if len(plan[i].uses) > 0 {
			sum += t.Size
			big = append(big, fmt.Sprintf("%s (%s)", t.Rel, sizeText(t.Size)))
		}
	}
	if sum <= limit {
		return nil
	}
	return errors.New("cannot replace the rows inside " + strings.Join(big, ", ") + ": views or foreign keys use it, so it is one transaction that locks the table and writes more WAL than the archive queue and the replicas can take (" +
		sizeText(limit) + "). Restore a copy, and change the rows from there in parts")
}
