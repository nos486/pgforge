package pgmigrate

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/pgcopy"
)

// pass compares the source with the records and copies what is missing or
// changed. final takes every changed piece, also one that was copied a
// moment ago. complete means every piece has a verified copy.
func (e *Engine) pass(ctx context.Context, final bool) (complete bool, err error) {
	n, err := e.passN(ctx, final, false)
	return err == nil && n == 0, err
}

type job struct {
	name  string
	table string
	size  int64
	first bool // no copy exists yet
	run   func(ctx context.Context) error
	// alone jobs split themselves into pieces and must not hold a worker.
	alone bool
}

// same reports whether the source piece is unchanged since the record.
func (f fingerprint) same(now fingerprint) bool {
	return f == now && f.Counters != "" && !strings.HasPrefix(f.Epoch, "/")
}

// recopyAfter spaces the copies of a piece that keeps changing.
func recopyAfter(r *record) time.Duration {
	return max(10*time.Minute, time.Duration(20*r.Seconds*float64(time.Second)))
}

// passN returns how many jobs were left to do at its start, apart from the
// changed pieces it leaves for later.
func (e *Engine) passN(ctx context.Context, final, unlogged bool) (int, error) {
	if out, err := e.Dst.Query(ctx, `SELECT pg_catalog.pg_is_in_recovery();`); err != nil {
		return 0, fmt.Errorf("target: %w", err)
	} else if out != "f" {
		return 0, fatal{ErrNotPrimary}
	}
	if err := e.checkShapes(ctx); err != nil {
		return 0, err
	}
	cat, err := e.readSource(ctx)
	if err != nil {
		return 0, err
	}
	e.last = cat
	if cat.timescale != "" && e.dstTS == "" {
		if err := e.lookUp(ctx); err != nil {
			return 0, err
		}
	}
	if !final {
		if err := e.lookAhead(ctx); err != nil {
			return 0, err
		}
	}
	recs, err := e.loadRecords(ctx)
	if err != nil {
		return 0, err
	}
	var jobs []job
	st := Status{Tables: len(cat.units), Logical: e.run.Logical}
	var logical *logicalState
	pending := 0
	if len(e.run.Logical) > 0 {
		if logical, err = e.checkLogical(ctx); err != nil {
			return 0, err
		}
		st.LogicalBehind = logical.behind
		problems := e.problems()
		for _, p := range []string{logical.stuck, logical.keeping()} {
			if p != "" {
				problems = append(problems, p)
			}
		}
		e.set(func(s *Status) { s.Problems = problems })
	}
	pause := map[string]*Pause{}
	seen := map[pieceKey]bool{}
	add := func(j job, r *record) {
		if r != nil {
			p := pause[j.table]
			if p == nil {
				p = &Pause{Table: j.table}
				pause[j.table] = p
			}
			p.Bytes += j.size
			// A split table used all the workers, a piece only one.
			if j.alone {
				p.Seconds += r.Seconds
			} else {
				p.Seconds += r.Seconds / float64(e.Opt.Workers)
			}
		}
		if r != nil && !j.first {
			st.Behind++
			st.BehindBytes += j.size
			if !final && time.Since(r.CopiedAt) < recopyAfter(r) {
				return
			}
		}
		jobs = append(jobs, j)
	}
	for _, u := range cat.units {
		if slices.Contains(e.run.Logical, u.key) {
			st.Pieces++
			st.Bytes += u.Size
			if !logical.ready[u.key] {
				pending++
				continue
			}
			st.LogicalReady++
			st.PiecesDone++
			st.BytesDone += u.Size
			if !e.run.Indexed[u.key] {
				jobs = append(jobs, job{name: "indexes of " + u.key, run: func(ctx context.Context) error {
					if err := e.buildIndexes(ctx, u.key); err != nil {
						return err
					}
					_, err := e.Dst.Query(ctx, "ANALYZE "+u.into.SQL()+";")
					return err
				}})
			}
			continue
		}
		if !u.ranges {
			k, fp := pieceKey{u.key, "", ""}, fingerprint{cat.epoch, u.fp[[2]string{}]}
			seen[k] = true
			r := recs[k]
			st.count(r, u.Size)
			if r == nil || !r.Fingerprint.same(fp) || (unlogged && u.unlogged) {
				add(job{name: u.Rel.String(), table: u.key, size: u.Size, first: r == nil, alone: len(u.Pieces) > 1, run: func(ctx context.Context) error { return e.copyWhole(ctx, u, fp) }}, r)
			}
			continue
		}
		for i, p := range u.Pieces {
			k, fp := pieceKey{u.key, p.From, p.To}, fingerprint{cat.epoch, u.fp[[2]string{p.From, p.To}]}
			seen[k] = true
			r := recs[k]
			st.count(r, p.Size)
			if r != nil && r.Fingerprint.same(fp) {
				continue
			}
			name := fmt.Sprintf("%s from %s", u.key, orStart(p.From))
			if r != nil && i < len(u.Pieces)-2 {
				// An old chunk rarely gets new rows; more often it was
				// compressed. Reading it is cheaper than copying it again.
				add(job{name: name, table: u.key, size: p.Size, run: func(ctx context.Context) error { return e.recheck(ctx, u, p, fp, r) }}, r)
				continue
			}
			add(job{name: name, table: u.key, size: p.Size, first: r == nil, run: func(ctx context.Context) error { return e.copyRange(ctx, u, p, fp) }}, r)
		}
	}
	// Chunks the source dropped, usually by its retention policy.
	for k := range recs {
		if seen[k] {
			continue
		}
		i := slices.IndexFunc(cat.units, func(u *unit) bool { return u.key == k.rel && u.ranges })
		if i < 0 {
			continue
		}
		u := cat.units[i]
		p := pgcopy.Piece{Rel: u.Rel, Kind: pgcopy.PieceRange, Column: u.Hyper.Dimensions[0].Column, Type: rangeTypes[u.Hyper.Dimensions[0].Type], From: k.from, To: k.to}
		jobs = append(jobs, job{name: fmt.Sprintf("remove %s from %s", u.key, orStart(k.from)), first: true, run: func(ctx context.Context) error { return e.clearRange(ctx, u, p) }})
	}
	for _, p := range pause {
		st.Pauses = append(st.Pauses, *p)
		st.PauseSeconds += p.Seconds
	}
	if n := len(e.run.Logical); n > 0 {
		size := int64(0)
		for _, u := range cat.units {
			if slices.Contains(e.run.Logical, u.key) {
				size += u.Size
			}
		}
		t := min(countBudget.Seconds(), float64(size)/countSpeed)
		st.Pauses = append(st.Pauses, Pause{Table: "counting the replicated rows (estimate)", Bytes: size, Seconds: t})
		st.PauseSeconds += t
	}
	if t := e.refreshSeconds(); t > 0 {
		st.Pauses = append(st.Pauses, Pause{Table: "materialized views", Seconds: t})
		st.PauseSeconds += t
	}
	slices.SortFunc(st.Pauses, func(a, b Pause) int { return cmp.Or(cmp.Compare(b.Seconds, a.Seconds), cmp.Compare(a.Table, b.Table)) })
	st.Pauses = st.Pauses[:min(len(st.Pauses), 50)]
	e.set(func(s *Status) {
		s.Pauses, s.PauseSeconds, s.Logical, s.LogicalReady, s.LogicalBehind = st.Pauses, st.PauseSeconds, st.Logical, st.LogicalReady, st.LogicalBehind
		s.Tables, s.Pieces, s.PiecesDone, s.Verified, s.Bytes, s.BytesDone, s.Rows, s.Behind, s.BehindBytes =
			st.Tables, st.Pieces, st.PiecesDone, st.Verified, st.Bytes, st.BytesDone, st.Rows, st.Behind, st.BehindBytes
	})
	slices.SortStableFunc(jobs, func(a, b job) int { return int(min(max(b.size-a.size, -1), 1)) })
	return len(jobs) + pending, e.runJobs(ctx, jobs, final)
}

// lookAhead tells the user early what would be missing after the switch or
// stop it: changed functions, and sessions that stay on the source.
func (e *Engine) lookAhead(ctx context.Context) error {
	if err := e.checkDefinitions(ctx); err != nil {
		return err
	}
	var who []string
	if e.run.Phase == PhaseFollowing {
		var err error
		if who, err = e.sessions(ctx); err != nil {
			return err
		}
	}
	e.set(func(s *Status) { s.Connected, s.Problems = who[:min(len(who), 30)], e.problems() })
	return nil
}

func orStart(s string) string {
	if s == "" {
		return "the start"
	}
	return s
}

func (s *Status) count(r *record, size int64) {
	s.Pieces++
	s.Bytes += size
	if r != nil {
		s.PiecesDone++
		s.BytesDone += size
		s.Rows += r.Digest.Rows
		if r.Verified {
			s.Verified++
		}
	}
}

// runJobs runs the jobs on the workers. A failed job is tried again; when it
// keeps failing the others still run, and the first error is returned.
func (e *Engine) runJobs(ctx context.Context, jobs []job, final bool) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		first error
	)
	if !final && e.Pause != nil && len(jobs) > 0 {
		stop := e.watchPause(ctx)
		defer stop()
	}
	e.slots = make(chan struct{}, e.Opt.Workers)
	alone := make(chan struct{}, 1) // one split table at a time: each holds a snapshot
	for _, j := range jobs {
		if e.hold.wait(ctx) != nil {
			break
		}
		slot := e.slots
		if j.alone {
			slot = alone
		} else {
			select {
			case slot <- struct{}{}:
			case <-ctx.Done():
			}
		}
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if j.alone {
				select {
				case slot <- struct{}{}:
				case <-ctx.Done():
					return
				}
			}
			defer func() { <-slot }()
			e.active(j.name, true)
			defer e.active(j.name, false)
			var err error
			for try := 0; ; try++ {
				if err = e.hold.wait(ctx); err != nil {
					break
				}
				err = j.run(ctx)
				if errors.Is(err, errLongHold) {
					try = -1
					continue
				}
				if err == nil || ctx.Err() != nil || try == 2 {
					break
				}
				e.Log.Warn("migration piece failed", "piece", j.name, "err", err)
				wait := time.Duration(1+try*4) * 5 * time.Second
				if final {
					wait = time.Second
				}
				select {
				case <-ctx.Done():
				case <-time.After(wait):
				}
			}
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if first == nil {
					first = fmt.Errorf("%s: %w", j.name, err)
				}
				if final {
					cancel()
				}
				return
			}
			e.set(func(s *Status) {
				if j.first && j.size > 0 {
					s.PiecesDone++
					s.Verified++
					s.BytesDone += j.size
				}
				if s.Switch != nil && s.Switch.Finished == nil {
					s.Switch.Pieces++
				}
			})
			e.mu.Lock()
			e.copied += j.size
			e.mu.Unlock()
		}()
	}
	wg.Wait()
	if first != nil {
		return first
	}
	return ctx.Err()
}

func (e *Engine) active(name string, on bool) {
	e.set(func(s *Status) {
		if on {
			s.Active = append(s.Active, name)
		} else if i := slices.Index(s.Active, name); i >= 0 {
			s.Active = slices.Delete(s.Active, i, i+1)
		}
	})
}

// target is the unit's table on the target.
func (u *unit) target() *pgcopy.Table {
	return &pgcopy.Table{Rel: u.into, Columns: u.Columns, Hyper: u.Hyper}
}

// stream copies one piece and returns the digest of what the source sent.
// The statements of before run in the transaction that loads the rows.
func (e *Engine) stream(ctx context.Context, snap *pgcopy.Snapshot, u *unit, p pgcopy.Piece, before ...string) (pgcopy.Digest, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	pr, pw := io.Pipe()
	dg := pgcopy.NewDigestWriter()
	out := make(chan error, 1)
	go func() {
		err := e.Src.CopyOut(ctx, snap, u.Table, p, io.MultiWriter(dg, &heldWriter{ctx, &e.hold, pw}))
		_ = pw.CloseWithError(err) // nil becomes io.EOF
		out <- err
	}()
	err := e.Dst.CopyIn(ctx, pgcopy.Load{Into: u.into, Columns: u.CopyColumns(), Before: before}, pr)
	_ = pr.CloseWithError(errors.New("the load stopped"))
	if err != nil {
		cancel()
		<-out
		return pgcopy.Digest{}, err
	}
	return dg.Digest(), <-out
}

func (e *Engine) digest(ctx context.Context, d pgcopy.DB, t *pgcopy.Table, p pgcopy.Piece) (pgcopy.Digest, error) {
	w := pgcopy.NewDigestWriter()
	err := d.CopyOut(ctx, nil, t, p, w)
	return w.Digest(), err
}

func (e *Engine) clearRange(ctx context.Context, u *unit, p pgcopy.Piece) error {
	k := pieceKey{u.key, p.From, p.To}
	q := "BEGIN;\n" + k.deleteSQL() + ";\n"
	if !u.cagg && p.From != "" && p.To != "" {
		q += "SELECT pg_catalog.count(*) FROM " + pgcopy.Ident(e.dstTS) + ".drop_chunks(" + pgcopy.Literal(u.into.SQL()) + ", older_than => " + pgcopy.Literal(p.To) + "::" + p.Type +
			", newer_than => " + pgcopy.Literal(p.From) + "::" + p.Type + ");\n"
	}
	// A chunk of the target can be larger than the range; then its rows go here.
	q += "DELETE FROM " + u.into.SQL()
	if w := p.Where(); w != "" {
		q += " WHERE " + w
	}
	_, err := e.Dst.Query(ctx, q+";\nCOMMIT;")
	return err
}

func (e *Engine) lookUp(ctx context.Context) (err error) {
	const find = `SELECT pg_catalog.quote_ident(n.nspname) FROM pg_catalog.pg_proc f JOIN pg_catalog.pg_namespace n ON n.oid = f.pronamespace WHERE f.proname = '%s' ORDER BY n.nspname = '_timescaledb_functions' DESC LIMIT 1;`
	if e.showChunk, err = e.Src.Query(ctx, fmt.Sprintf(find, "show_chunk")); err != nil {
		return err
	}
	if e.createChunk, err = e.Dst.Query(ctx, fmt.Sprintf(find, "create_chunk")); err != nil {
		return err
	}
	e.dstTS, err = e.Dst.TimescaleSchema(ctx)
	return err
}

// makeChunks creates the target's chunks with the source's bounds. It comes
// before the load because a transaction that creates a chunk blocks every
// other one that needs a new chunk of the table until it ends. Without it the
// load creates the chunks itself, so an error does not matter.
func (e *Engine) makeChunks(ctx context.Context, u *unit, p pgcopy.Piece) {
	if e.showChunk == "" || e.createChunk == "" {
		return
	}
	var slices []json.RawMessage
	err := e.Src.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_agg(s.slices), '[]') FROM timescaledb_information.chunks k, `+e.showChunk+`.show_chunk(pg_catalog.format('%I.%I', k.chunk_schema, k.chunk_name)::pg_catalog.regclass) s
WHERE k.hypertable_schema = `+pgcopy.Literal(u.Schema)+` AND k.hypertable_name = `+pgcopy.Literal(u.Name)+`
 AND coalesce(k.range_start::text, k.range_start_integer::text, '') = `+pgcopy.Literal(p.From)+` AND coalesce(k.range_end::text, k.range_end_integer::text, '') = `+pgcopy.Literal(p.To)+`;`, &slices)
	if err != nil {
		return
	}
	for _, s := range slices {
		if _, err := e.Dst.Query(ctx, `SELECT 1 FROM `+e.createChunk+`.create_chunk(`+pgcopy.Literal(u.into.SQL())+`, `+pgcopy.Literal(string(s))+`);`); err != nil {
			e.Log.Info("chunk not created before the load", "table", u.key, "from", p.From, "err", err)
			return
		}
	}
}

// copyRange replaces one time range of a hypertable on the target.
func (e *Engine) copyRange(ctx context.Context, u *unit, p pgcopy.Piece, fp fingerprint) error {
	start := time.Now()
	if err := e.clearRange(ctx, u, p); err != nil {
		return err
	}
	e.makeChunks(ctx, u, p)
	d, err := e.stream(ctx, nil, u, p)
	if err != nil {
		return err
	}
	if err := e.compress(ctx, u, p); err != nil {
		return err
	}
	r := &record{Rel: u.key, From: p.From, To: p.To, Fingerprint: fp, Digest: d, Bytes: p.Size, Seconds: time.Since(start).Seconds(), CopiedAt: start.UTC()}
	t := u.target()
	p.Rel = u.into
	got, err := e.digest(ctx, e.Dst, t, p)
	if err != nil {
		return err
	}
	return e.saveVerified(ctx, r, got)
}

// saveVerified records a copy whose rows on the target are the ones the
// source sent.
func (e *Engine) saveVerified(ctx context.Context, r *record, got pgcopy.Digest) error {
	if !r.Digest.Same(got) {
		return fmt.Errorf("the target holds other rows than the source sent (%d rows sent, %d found)", r.Digest.Rows, got.Rows)
	}
	r.Verified = true
	_, err := e.Dst.Query(ctx, r.saveSQL()+";")
	return err
}

func (e *Engine) compress(ctx context.Context, u *unit, p pgcopy.Piece) error {
	if !p.Compressed {
		return nil
	}
	if _, err := e.Dst.Query(ctx, p.CompressRangeSQL(e.dstTS, u.into)+";"); err != nil {
		return fmt.Errorf("compress: %w", err)
	}
	return nil
}

// recheck reads a piece whose counters changed and copies it only when its
// rows did.
func (e *Engine) recheck(ctx context.Context, u *unit, p pgcopy.Piece, fp fingerprint, r *record) error {
	d, err := e.digest(ctx, e.Src, u.Table, p)
	if err != nil {
		return err
	}
	if !d.Same(r.Digest) {
		return e.copyRange(ctx, u, p, fp)
	}
	if err := e.compress(ctx, u, p); err != nil {
		return err
	}
	c := *r
	c.Fingerprint, c.Bytes = fp, p.Size
	_, err = e.Dst.Query(ctx, c.saveSQL()+";")
	return err
}

// copyWhole replaces a plain table. A large one is read by several workers
// in one snapshot, and a copy that was cut off goes on with the parts it has
// when the table did not change since its start.
func (e *Engine) copyWhole(ctx context.Context, u *unit, fp fingerprint) error {
	start := time.Now()
	var pt *parts
	var have map[string]*pgcopy.Digest
	if len(u.Pieces) > 1 {
		pt = newParts(u, fp)
		var err error
		if have, err = e.loadParts(ctx, pt); err != nil {
			return err
		}
	}
	resumed := len(have) > 0
	if !resumed {
		// CASCADE is not needed: foreign keys come at the switch.
		if _, err := e.Dst.Query(ctx, "BEGIN;\n"+pieceKey{u.key, "", ""}.deleteSQL()+";\n"+deleteParts(u.key)+";\nTRUNCATE "+u.into.SQL()+";\nCOMMIT;"); err != nil {
			return err
		}
	}
	var snap *pgcopy.Snapshot
	if len(u.Pieces) > len(have) && len(u.Pieces) > 1 {
		lock := []pgcopy.Rel{}
		for _, p := range u.Pieces {
			if !slices.Contains(lock, p.Rel) {
				lock = append(lock, p.Rel)
			}
		}
		var err error
		if snap, err = e.Src.ExportSnapshot(ctx, lock); err != nil {
			return err
		}
	}
	sent, err := e.each(ctx, u.Pieces, func(ctx context.Context, p pgcopy.Piece) (pgcopy.Digest, error) {
		if pt == nil {
			return e.stream(ctx, snap, u, p)
		}
		return e.copyPart(ctx, snap, u, p, pt, have)
	})
	snap.Close()
	if err != nil {
		return err
	}
	if resumed {
		// The parts come from different moments. They only fit together when
		// nothing changed in between.
		if ok, err := e.unchanged(ctx, u, fp); err != nil {
			return err
		} else if !ok {
			if _, err := e.Dst.Query(ctx, deleteParts(u.key)+";"); err != nil {
				return err
			}
			return errors.New("the table changed while its copy was interrupted, so it is copied from the start")
		}
	}
	if u.Hyper != nil {
		all := pgcopy.Piece{Rel: u.Rel, Kind: pgcopy.PieceAll, Compressed: len(u.Pieces) == 1 && u.Pieces[0].Compressed}
		if err := e.compress(ctx, u, all); err != nil {
			return err
		}
	}
	if err := e.buildIndexes(ctx, u.key); err != nil {
		return err
	}
	if _, err := e.Dst.Query(ctx, "ANALYZE "+u.into.SQL()+";"); err != nil {
		return err
	}
	pieces := []pgcopy.Piece{{Rel: u.into, Kind: pgcopy.PieceAll}}
	if u.Hyper == nil {
		l, err := e.Dst.List(ctx, nil, []pgcopy.Selector{u.into}, pgcopy.ListOptions{PieceSize: e.PieceSize})
		if err != nil {
			return err
		}
		pieces = l[0].Pieces
	}
	t := u.target()
	read := func(ctx context.Context, p pgcopy.Piece) (pgcopy.Digest, error) { return e.digest(ctx, e.Dst, t, p) }
	var got pgcopy.Digest
	if len(u.Pieces) > 1 {
		if got, err = e.each(ctx, pieces, read); err != nil {
			return err
		}
	} else {
		// This job holds a worker. When the table is over the size limit here,
		// waiting for more of them could block all of them.
		for _, p := range pieces {
			d, err := read(ctx, p)
			if err != nil {
				return err
			}
			got.Add(d)
		}
	}
	// Whatever the comparison says, these parts are used up.
	if _, err := e.Dst.Query(ctx, deleteParts(u.key)+";"); err != nil {
		return err
	}
	return e.saveVerified(ctx, &record{Rel: u.key, Fingerprint: fp, Digest: sent, Bytes: u.Size, Seconds: time.Since(start).Seconds(), CopiedAt: start.UTC()}, got)
}

// each runs f for every piece on the free workers and adds the digests up. A
// single piece runs in the caller's worker.
func (e *Engine) each(ctx context.Context, pieces []pgcopy.Piece, f func(context.Context, pgcopy.Piece) (pgcopy.Digest, error)) (pgcopy.Digest, error) {
	var sum pgcopy.Digest
	if len(pieces) == 1 {
		return f(ctx, pieces[0])
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		first error
	)
	for _, p := range pieces {
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case e.slots <- struct{}{}:
			case <-ctx.Done():
				return
			}
			defer func() { <-e.slots }()
			d, err := f(ctx, p)
			mu.Lock()
			defer mu.Unlock()
			if err != nil && first == nil {
				first = err
				cancel()
			}
			sum.Add(d)
		}()
	}
	wg.Wait()
	if first == nil {
		first = ctx.Err()
	}
	return sum, first
}

// buildIndexes creates a plain table's indexes and constraints after its
// first copy. One that cannot be created becomes a problem.
func (e *Engine) buildIndexes(ctx context.Context, table string) error {
	e.mu.Lock()
	done := e.run.Indexed[table]
	e.mu.Unlock()
	if done {
		return nil
	}
	// One at a time, because each can write as much WAL as the rows did.
	failed := map[string]string{}
	for _, id := range e.run.Indexes[table] {
		if err := e.hold.wait(ctx); err != nil {
			return err
		}
		f, err := e.restore(ctx, []string{id})
		if err != nil {
			return err
		}
		maps.Copy(failed, f)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	maps.Copy(e.run.Failed, failed)
	e.run.Indexed[table] = true
	e.st.Problems = e.problems()
	return nil
}

// finishCopy creates what had to wait for the first copy.
func (e *Engine) finishCopy(ctx context.Context) error {
	if e.Pause != nil {
		stop := e.watchPause(ctx)
		defer stop()
	}
	failed, err := e.restore(ctx, e.run.Late)
	if err != nil {
		return err
	}
	maps.Copy(e.run.Failed, failed)
	if err := e.retryFailed(ctx); err != nil {
		return err
	}
	if err := e.firstRefresh(ctx); err != nil {
		return err
	}
	e.set(func(s *Status) { s.Problems = e.problems() })
	var q []string
	if ts, err := e.Dst.TimescaleSchema(ctx); err != nil {
		return err
	} else if ts != "" {
		if err := e.Dst.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.format('ANALYZE %I.%I', hypertable_schema, hypertable_name)), '[]') FROM timescaledb_information.hypertables;`, &q); err != nil {
			return err
		}
	}
	for _, a := range e.run.Caggs {
		q = append(q, "ANALYZE "+a.Target.SQL())
	}
	for _, s := range q {
		if _, err := e.Dst.Query(ctx, s+";"); err != nil {
			return err
		}
	}
	return nil
}
