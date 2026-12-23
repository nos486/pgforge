package pgmigrate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/pgcopy"
)

// parts are the pieces of one large plain table. Each is recorded in the
// transaction that loads its rows, so a cut link or a restart costs only the
// parts that were under way.
type parts struct {
	rel string
	// id stands for the state of the table and its division into pieces.
	// Parts with another id belong to an older copy.
	id string
}

func newParts(u *unit, fp fingerprint) *parts {
	h := sha256.New()
	_, _ = io.WriteString(h, fp.Epoch+"\n"+fp.Counters+"\n")
	for _, p := range u.Pieces {
		_, _ = io.WriteString(h, partName(p)+"\n")
	}
	return &parts{rel: u.key, id: hex.EncodeToString(h.Sum(nil))}
}

func partName(p pgcopy.Piece) string { return p.Rel.SQL() + " " + p.From + "-" + p.To }

func deleteParts(rel string) string {
	return `DELETE FROM ` + StateSchema + `.part WHERE rel = ` + pgcopy.Literal(rel)
}

// loadParts returns the parts that are on the target already. A nil digest
// means that the rows arrived but their digest was not noted any more.
func (e *Engine) loadParts(ctx context.Context, pt *parts) (map[string]*pgcopy.Digest, error) {
	var l []struct {
		Name   string         `json:"name"`
		Digest *pgcopy.Digest `json:"digest"`
	}
	err := e.Dst.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('name', name, 'digest', digest)), '[]') FROM `+StateSchema+`.part
WHERE rel = `+pgcopy.Literal(pt.rel)+` AND copy = `+pgcopy.Literal(pt.id)+`;`, &l)
	m := make(map[string]*pgcopy.Digest, len(l))
	for _, p := range l {
		m[p.Name] = p.Digest
	}
	return m, err
}

// copyPart copies one part, or takes the one that is there.
func (e *Engine) copyPart(ctx context.Context, snap *pgcopy.Snapshot, u *unit, p pgcopy.Piece, pt *parts, have map[string]*pgcopy.Digest) (pgcopy.Digest, error) {
	name := partName(p)
	d, ok := have[name]
	if d != nil {
		return *d, nil
	}
	var got pgcopy.Digest
	var err error
	if ok {
		got, err = e.digest(ctx, e.Src, u.Table, p)
	} else {
		got, err = e.stream(ctx, snap, u, p, `INSERT INTO `+StateSchema+`.part (rel, name, copy) VALUES (`+pgcopy.Literal(pt.rel)+`, `+pgcopy.Literal(name)+`, `+pgcopy.Literal(pt.id)+`)`)
	}
	if err != nil {
		return got, err
	}
	b, err := json.Marshal(got)
	if err != nil {
		return got, err
	}
	_, err = e.Dst.Query(ctx, `UPDATE `+StateSchema+`.part SET digest = `+pgcopy.Literal(string(b))+` WHERE rel = `+pgcopy.Literal(pt.rel)+` AND name = `+pgcopy.Literal(name)+`;`)
	return got, err
}

// unchanged reads the counters of a plain table again.
func (e *Engine) unchanged(ctx context.Context, u *unit, fp fingerprint) (bool, error) {
	epoch, err := e.Src.Query(ctx, epochSQL)
	if err != nil {
		return false, err
	}
	l, err := plainStats(ctx, e.Src)
	if err != nil {
		return false, err
	}
	i := slices.IndexFunc(l, func(r relStat) bool { return r.Rel == u.Rel })
	return i >= 0 && fp.same(fingerprint{epoch, l[i].Counters}), nil
}

// hold stops the running copies while the target needs a rest. The pieces
// keep their place: only their next write waits.
type hold struct {
	mu sync.Mutex
	ch chan struct{} // closed when the hold ends, nil without one
}

func (h *hold) set(on bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if on && h.ch == nil {
		h.ch = make(chan struct{})
	} else if !on && h.ch != nil {
		close(h.ch)
		h.ch = nil
	}
}

func (h *hold) wait(ctx context.Context) error { return h.waitMax(ctx, 0) }

// waitMax gives up with errLongHold after limit, unless it is 0.
func (h *hold) waitMax(ctx context.Context, limit time.Duration) error {
	h.mu.Lock()
	ch := h.ch
	h.mu.Unlock()
	if ch == nil {
		return ctx.Err()
	}
	var late <-chan time.Time
	if limit > 0 {
		t := time.NewTimer(limit)
		defer t.Stop()
		late = t.C
	}
	select {
	case <-ch:
	case <-ctx.Done():
	case <-late:
		return errLongHold
	}
	return ctx.Err()
}

// longHold is how long a stream may stand still. Its snapshot keeps vacuum
// on the source from removing dead rows, so a longer rest gives it up and
// reads the piece again later.
const longHold = 2 * time.Hour

var errLongHold = errors.New("the copy had to wait too long and lets go of the source")

type heldWriter struct {
	ctx context.Context
	e   *Engine
	w   io.Writer
}

func (w *heldWriter) Write(p []byte) (int, error) {
	if err := w.e.hold.waitMax(w.ctx, longHold); err != nil {
		return 0, err
	}
	// Only the next look at the synchronous replica lets more through.
	if w.e.synced.Load() && w.e.sent.Add(int64(len(p))) > copySyncBytes {
		w.e.hold.set(true)
		w.e.lookNow()
	}
	return w.w.Write(p)
}

const (
	// pauseEvery is how often the target is asked whether it needs a rest.
	pauseEvery = 10 * time.Second
	// The synchronous replica is asked about more often: a second of copying
	// can be half a minute of waiting for the applications when its link is
	// slow. While it lacks more than copySyncLag the copy is held, and a chunk
	// is compressed when it lacks less than compressSyncLag.
	syncEvery             = 250 * time.Millisecond
	copySyncLag     int64 = 16 << 20
	copySyncBytes   int64 = 16 << 20 // copied between two looks at most
	compressSyncLag int64 = 4 << 20
)

// watchPause asks once, then again and again until the returned function is
// called.
func (e *Engine) watchPause(ctx context.Context) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	var rest string // what Pause said last
	var asked time.Time
	ask := func() time.Duration {
		if time.Since(asked) >= pauseEvery {
			rest, asked = e.Pause(ctx), time.Now()
		}
		why, next := rest, time.Until(asked.Add(pauseEvery))
		if e.SyncLag != nil {
			lag, sync := e.SyncLag(ctx)
			e.synced.Store(sync)
			e.sent.Store(0)
			if why == "" && e.draining.Load() && lag > compressSyncLag {
				why = fmt.Sprintf("the synchronous replica is %d MB behind; the next chunk is compressed when it has caught up", lag>>20)
			} else if why == "" && lag > copySyncLag {
				why = fmt.Sprintf("the synchronous replica is %d MB behind, and every commit on this cluster waits for it", lag>>20)
			}
			if sync {
				next = syncEvery
			}
		}
		if ctx.Err() == nil {
			e.hold.set(why != "")
			e.set(func(s *Status) { s.Waiting = why })
		}
		return next
	}
	next := ask()
	e.watched.Store(true)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case <-e.wake:
			case <-time.After(next):
			}
			next = ask()
		}
	}()
	return func() {
		e.watched.Store(false)
		cancel()
		<-done
		e.synced.Store(false)
		e.hold.set(false)
		e.set(func(s *Status) { s.Waiting = "" })
	}
}

// lookNow makes watchPause ask at once.
func (e *Engine) lookNow() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

// compressTurn waits until a chunk may be compressed. Nothing can hold back
// the WAL of a chunk once it is on its way. So the synchronous replica gets
// to catch up first, with the other workers held, and one chunk goes at a
// time. During the switch nothing waits: the application is stopped for it.
func (e *Engine) compressTurn(ctx context.Context) (done func(), err error) {
	if e.SyncLag == nil || !e.watched.Load() {
		return func() {}, ctx.Err()
	}
	select {
	case e.compressing <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer e.draining.Store(false)
	for {
		if lag, sync := e.SyncLag(ctx); !sync || lag <= compressSyncLag || !e.watched.Load() {
			break
		}
		if !e.draining.Swap(true) {
			e.lookNow()
		}
		select {
		case <-ctx.Done():
		case <-time.After(syncEvery):
		}
		if ctx.Err() != nil {
			break
		}
	}
	if err := ctx.Err(); err != nil {
		<-e.compressing
		return nil, err
	}
	return func() { <-e.compressing }, nil
}
