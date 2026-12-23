package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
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

// brakeSync is how far the synchronous replica may be behind at most. Over a slow
// link it is what goes through in brakeWait.
var brakeSync int64 = 64 << 20

const (
	// brakeGrace is what a program needs to start.
	brakeGrace = 2 * time.Second
	// brakeStart is how long one that tells when it runs may take, on a busy server.
	brakeStart = 20 * time.Second
	// brakeWait is how long the WAL of the restore may make commits wait.
	brakeWait = 4 * time.Second
	// brakeDelay is about how long the restore still writes when the brake is pulled.
	brakeDelay = 300 * time.Millisecond
	// The slices between two looks with a synchronous replica.
	brakeSlice, brakeSliceMin, brakeSliceMax = 200 * time.Millisecond, 100 * time.Millisecond, 2 * time.Second
	// brakeSyncTx is the largest transaction that nothing can hold back.
	brakeSyncTx = 512 << 20
)

// pace measures the link to the synchronous replica and the restore, both in
// bytes per second, while the restore runs.
type pace struct {
	link, load float64
	rate       float64 // of the restore since the last look
	last       migrationWAL
	at         time.Time
	slice      time.Duration
}

// look takes what was read after the restore ran, or was held, since the last look.
func (p *pace) look(w migrationWAL, now time.Time, held bool) {
	d := now.Sub(p.at).Seconds()
	if !p.at.IsZero() && d > 0 {
		// While the restore is held the link is busy; otherwise it may only have
		// carried what there was.
		got := float64(w.LSN-w.Sync) - float64(p.last.LSN-p.last.Sync)
		if held && w.Sync > 0 && got >= 0 || got/d > p.link && p.link > 0 {
			if p.link == 0 {
				p.link = got / d
			}
			p.link += (got/d - p.link) / 4
		}
		if !held {
			p.rate = float64(w.LSN-p.last.LSN) / d
			p.load = max(p.rate, p.load)
		}
	}
	p.last, p.at = w, now
}

// limit is how far the replica may be behind.
func (p *pace) limit() int64 {
	if p.link == 0 {
		return min(8<<20, brakeSync)
	}
	return min(max(int64(p.link*brakeWait.Seconds()), 2<<20), brakeSync)
}

// hold tells whether the restore has to wait. It goes on when half is through,
// because the next slice adds to what is left.
func (p *pace) hold(held bool) bool {
	if held {
		return p.last.Sync > p.limit()/2
	}
	return p.last.Sync+int64(p.rate*brakeDelay.Seconds()) > p.limit()
}

// usualLoad is about how fast a restore writes WAL. A quiet moment says nothing
// about the next table.
const usualLoad = 60 << 20

// next is the time to the next look: a slice of the restore writes no more than
// half the limit.
func (p *pace) next(held bool) time.Duration {
	grown := max(2*p.slice, brakeSlice)
	p.slice = brakeSlice
	if !held {
		p.slice = min(grown, brakeSliceMax)
	}
	if !held && p.link < walMade {
		p.slice = min(p.slice, time.Duration(float64(p.limit())/2/max(p.load, usualLoad)*float64(time.Second)))
	}
	p.slice = max(p.slice, brakeSliceMin)
	return p.slice
}

// share is the part of a processor the client programs get while they load over
// a slow link. Freezing them takes a few tenths of a second, in which they would
// write more than the link carries in half a minute.
type share struct {
	mu  sync.Mutex
	on  bool
	cpu float64
}

const shareMin, shareMax = 0.01, 2.0

// look adapts the share: the restore should write about twice what the link takes,
// so that the link is always busy. How much a processor loads depends on the data.
func (s *share) look(p *pace, was bool) (changed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.on {
		return false
	}
	old := s.cpu
	if was || p.rate < 100<<10 { // held, or between two tables
		return false
	}
	s.cpu = min(max(s.cpu*min(max(2*p.link/p.rate, 0.2), 1.3), shareMin), shareMax)
	return s.cpu > old*1.1 || s.cpu < old*0.9
}

// throttle gives the client programs a small share during a load over a slow
// link, until the returned function is called.
func (o *op) throttle() (stop func()) {
	if !o.slowLink() {
		return func() {}
	}
	o.share.mu.Lock()
	// A whole processor loads up to 1 GB per second.
	o.share.on, o.share.cpu = true, min(max(2*float64(o.rate.BytesPerSecond)/(1<<30), 0.02), shareMax)
	o.share.mu.Unlock()
	o.setShare()
	return func() {
		o.share.mu.Lock()
		o.share.on = false
		o.share.mu.Unlock()
		o.setShare()
	}
}

func (o *op) setShare() {
	o.share.mu.Lock()
	defer o.share.mu.Unlock()
	quota := "-1"
	if o.share.on {
		quota = strconv.Itoa(int(o.share.cpu * 100000))
	}
	if out, err := o.l.docker(context.Background(), "update", "--cpu-period", "100000", "--cpu-quota", quota, o.l.B.own(logicalContainer)).CombinedOutput(); err != nil && o.l.B.Log != nil {
		o.l.B.Log.Warn("could not limit the restore for a slow link", "err", err, "output", strings.TrimSpace(string(out)))
	}
}

// gate holds new programs back while it is closed.
type gate struct {
	mu   sync.Mutex
	ch   chan struct{} // nil while open
	last time.Time     // when the last program started
	// dir is where programs leave a file when they run (see running), up are
	// the files that are still to come.
	dir string
	n   int
	up  []string
	// blind is when a program started that leaves no file.
	blind time.Time
}

// starting reports whether a program is still on its way into the container.
func (g *gate) starting() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if time.Since(g.blind) < brakeGrace {
		return true
	}
	if time.Since(g.last) > brakeStart { // it did not start at all
		g.up = nil
	}
	g.up = slices.DeleteFunc(g.up, func(f string) bool {
		_, err := os.Stat(f)
		return err == nil
	})
	return len(g.up) > 0
}

// running makes a program tell that it runs: a restore writes much in the time that
// would otherwise have to be allowed for the start.
// The caller holds g.mu.
func (g *gate) running(program string, args []string) []string {
	if g.dir == "" {
		g.blind = g.last
		return append([]string{program}, args...)
	}
	g.n++
	name := "started-" + strconv.Itoa(g.n)
	g.up = append(g.up, filepath.Join(g.dir, name))
	return append([]string{"sh", "-c", `: > "$0"; exec "$@"`, "/work/" + name, program}, args...)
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

// wait returns when a program may start, and how.
func (g *gate) wait(ctx context.Context, program string, args []string) []string {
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
	return g.running(program, args)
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
	if o.syncReplica = w.SyncReplica; w.SyncReplica {
		if _, err := o.syncRate(ctx); err != nil {
			return nil, err
		}
	}
	o.gate.mu.Lock()
	o.gate.dir = o.l.B.path(o.l.work())
	o.gate.mu.Unlock()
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
			default:
				for o.gate.starting() && ctx.Err() == nil {
					time.Sleep(10 * time.Millisecond)
				}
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
		var pc pace
		if o.rate != nil {
			pc.link = float64(o.rate.BytesPerSecond)
		}
		var drained chan struct{} // a chunk waits to be compressed
		for {
			w, err := b.wal(ctx, db)
			why := ""
			if err == nil { // the restore itself tells when the server is down
				pc.look(w, time.Now(), held)
				if why = w.why(b.queueMax()); why == "" && w.SyncReplica && pc.hold(held) {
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
				was := held
				set(why != "")
				o.setWaiting(why)
				if w.SyncReplica && o.share.look(&pc, was) {
					o.setShare()
				}
			}
			next := brakeEvery
			if err == nil && w.SyncReplica {
				next = min(pc.next(held || drained != nil), brakeEvery)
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

// slowRestore is how long commits of the applications may wait for one statement
// of a restore without a yes.
var slowRestore = 20 * time.Second // a variable for tests

// slowAsk is a statement worth measuring the link for.
var slowAsk int64 = 32 << 20

func (o *op) syncRate(ctx context.Context) (*SyncRate, error) {
	if o.rate == nil {
		r, err := measureSync(func(sql string) (string, error) { return o.db("postgres").Query(ctx, sql) })
		if err != nil {
			return nil, fmt.Errorf("measure the synchronous replica: %w", err)
		}
		o.rate = r
	}
	return o.rate, nil
}

// slowFits refuses a restore whose largest statement would stop the commits of
// every application for long: nothing can hold back an index build or the
// compression of a chunk. what names the statement, bytes is about its WAL.
func (o *op) slowFits(ctx context.Context, what string, bytes int64, slowOK bool) error {
	if bytes < slowAsk {
		return nil
	}
	rate, err := o.syncRate(ctx)
	if err != nil {
		return err
	}
	wait := rate.Wait(bytes)
	if wait <= slowRestore {
		return nil
	}
	msg := fmt.Sprintf("%s writes about %s to the WAL in one piece, and the synchronous replica takes about %.1f MB/s: every commit of every application would wait up to about %s",
		what, sizeText(bytes), float64(rate.BytesPerSecond)/(1<<20), wait.Round(time.Second))
	if slowOK {
		o.warnf("%s", msg)
		return nil
	}
	return errors.New(msg + `. Nothing was restored. Start it again with "Go on even if applications have to wait", at a quiet time if possible`)
}

// indexWAL is about what the largest index of a table writes.
func indexWAL(table int64) int64 { return table / 5 }

// largestPiece is the largest statement of a table restore.
func largestPiece(tables []*TableBackup, ddl []tableDDL) (what string, bytes int64) {
	for i, t := range tables {
		if n := indexWAL(t.Size); t.Hyper == nil && n > bytes && indexHeader.MatchString(ddl[i].post) {
			what, bytes = "an index of "+t.Rel.String(), n
		}
		for _, p := range t.Pieces {
			// A piece can hold many chunks, and each is compressed on its own.
			if n := min(p.Size, 2*t.Size/int64(max(1, len(t.Slices)))) / 4; p.Compressed && p.Kind == pgcopy.PieceRange && n > bytes {
				what, bytes = "compressing "+p.String()+" of "+t.Rel.String(), n
			}
		}
	}
	return what, bytes
}

// indexHeader is what pg_dump writes above a statement that builds an index.
var indexHeader = regexp.MustCompile(`(?m)^-- Name: .*; Type: (INDEX|CONSTRAINT); .*$`)

// apart lets the synchronous replica catch up before every index, so that their waits
// do not add up.
func (o *op) apart(post string) string {
	if !o.syncReplica {
		return post
	}
	return indexHeader.ReplaceAllStringFunc(post, func(h string) string { return awaitSync + h })
}

// slowLink reports whether the synchronous replica is slower than the restore.
func (o *op) slowLink() bool {
	return o.syncReplica && o.rate != nil && o.rate.Synchronous && o.rate.BytesPerSecond < walMade
}

// The first read of new rows, by an index build or by autovacuum, marks their pages
// and writes the whole table to the WAL once more. Over a slow link that has to
// happen at the speed of the link: autovacuum stays away from the new tables, and a
// VACUUM of our own does it after the load.

// holdAutovacuum turns autovacuum off for tables and their partitions or chunks, and
// returns those it changed.
func (o *op) holdAutovacuum(ctx context.Context, d pgcopy.DB, tables []pgcopy.Rel) ([]string, error) {
	if !o.slowLink() || len(tables) == 0 {
		return nil, nil
	}
	var l []string
	for _, t := range tables {
		l = append(l, quoteLiteral(t.SQL()))
	}
	var out []string
	if err := d.QueryJSON(ctx, `WITH RECURSIVE t AS (SELECT x::pg_catalog.regclass::pg_catalog.oid AS oid FROM pg_catalog.unnest(ARRAY[`+strings.Join(l, ", ")+`]) x
 UNION SELECT i.inhrelid FROM t JOIN pg_catalog.pg_inherits i ON i.inhparent = t.oid)
SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.format('%I.%I', n.nspname, c.relname) ORDER BY c.oid), '[]') FROM t JOIN pg_catalog.pg_class c ON c.oid = t.oid JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind = 'r' AND NOT coalesce(pg_catalog.array_to_string(c.reloptions, ' ') LIKE '%autovacuum_enabled%', false);`, &out); err != nil {
		return nil, err
	}
	return out, alterEach(ctx, d, out, "SET (autovacuum_enabled = off)")
}

func alterEach(ctx context.Context, d pgcopy.DB, tables []string, what string) error {
	if len(tables) == 0 {
		return nil
	}
	var sql strings.Builder
	for _, t := range tables {
		sql.WriteString("ALTER TABLE IF EXISTS " + t + " " + what + ";\n")
	}
	_, err := d.Query(ctx, sql.String())
	return err
}

// markLoaded marks the pages of loaded tables at the speed of the link.
func (o *op) markLoaded(ctx context.Context, d pgcopy.DB, tables []pgcopy.Rel) error {
	if !o.slowLink() || len(tables) == 0 {
		return nil
	}
	o.step("mark the loaded rows, at the speed of the synchronous replica", int64(len(tables)))
	// Every page that changes costs 20 and writes about 8 kB.
	rate := float64(o.rate.BytesPerSecond) * 0.7
	pages := max(1, int(rate*0.05/8192))
	delay := min(100, float64(pages)*8192/rate*1000)
	set := fmt.Sprintf("SET vacuum_cost_page_dirty = 20;\nSET vacuum_cost_page_hit = 0;\nSET vacuum_cost_page_miss = 0;\nSET vacuum_cost_limit = %d;\nSET vacuum_cost_delay = %.1f;\n", pages*20, delay)
	for _, t := range tables {
		if _, err := d.Query(ctx, set+awaitSync+"VACUUM (INDEX_CLEANUP off, TRUNCATE off) "+t.SQL()+";"); err != nil {
			return fmt.Errorf("vacuum %s: %w", t, err)
		}
		o.progress(1)
	}
	return nil
}

// overwriteFits refuses to replace so many rows inside a live table that the
// replicas are lost: one transaction writes all of it at once, and nothing can
// hold it back.
func (o *op) overwriteFits(ctx context.Context, b *LogicalBrake, tables []*TableBackup, plan []replacePlan, slowOK bool) error {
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
		if !slowOK {
			rate, err := o.syncRate(ctx)
			if err != nil {
				return err
			}
			if rate.Synchronous && rate.BytesPerSecond < walMade {
				limit = min(limit, rate.BytesPerSecond*int64(slowRestore/time.Second))
			}
		}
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
