// Package siem ships the controller's hash-chained audit log to a SIEM (plan
// §14): RFC 5424 syslog over TCP+TLS, TCP or UDP, and/or a JSON-lines file.
//
// Each sink has its own cursor (id and hash of the last entry shipped) kept in
// the controller database next to the log, so a restart or a restored backup
// resumes where it stopped. Entries go out one sink at a time in id order, the
// order in which they were chained. Delivery is at least once: after a failure
// the unconfirmed part of a batch is sent again, so receivers should
// deduplicate on the entry id (or hash). Every record carries id, hash and
// prev_hash, so the chain can be verified on the SIEM side too.
package siem

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/store"
)

// Sink receives audit entries in order.
type Sink interface {
	// Name is the kind of sink ("syslog", "file").
	Name() string
	// Target is the destination (address or path). The cursor is kept per
	// name and target: a new SIEM address receives the whole log, and going
	// back to an old one resumes where it stopped.
	Target() string
	// Write delivers entries in order and returns how many of them, from the
	// start, are known to be delivered. A returned error makes the shipper
	// close the sink, wait, and retry from the first undelivered entry.
	Write(ctx context.Context, recs []Record) (int, error)
	// Close drops any connection; the next Write reconnects.
	Close() error
}

// Resumer is implemented by sinks that can tell what they already hold (the
// file sink reads its last line), so a crash between a write and the cursor
// update does not duplicate entries.
type Resumer interface {
	LastShipped() (id int64, hash string, ok bool, err error)
}

// Record is one shipped audit entry.
type Record struct {
	store.AuditEntry
	Source string `json:"source"`
	Host   string `json:"host,omitempty"`
	// Chain is "ok", or "broken" when the entry does not follow the previous
	// one shipped (tampering or a restored older database).
	Chain string `json:"chain"`
}

// Store is what the shipper needs from the controller store.
type Store interface {
	AuditAfter(ctx context.Context, after int64, limit int) ([]store.AuditEntry, error)
	AuditHead(ctx context.Context) (int64, string, error)
	AuditCursor(ctx context.Context, sink string) (int64, string, error)
	SetAuditCursor(ctx context.Context, sink string, id int64, hash string) error
	AuditChainAfter(ctx context.Context, id int64, hash string) (*store.AuditChain, error)
}

// SinkStatus is the export state of one sink.
type SinkStatus struct {
	Name          string    `json:"name"`
	Target        string    `json:"target"`
	LastID        int64     `json:"last_id"`
	LastHash      string    `json:"last_hash,omitempty"`
	LastShippedAt time.Time `json:"last_shipped_at,omitzero"`
	Shipped       int64     `json:"shipped"` // since the controller started
	Lag           int64     `json:"lag"`     // entries not shipped yet
	Failures      int       `json:"failures"`
	LastError     string    `json:"last_error,omitempty"`
	LastErrorAt   time.Time `json:"last_error_at,omitzero"`
	ChainBrokenAt int64     `json:"chain_broken_at,omitempty"`
}

// CursorKey is the key under which the position of a sink is stored.
func CursorKey(k Sink) string { return k.Name() + " " + k.Target() }

// Shipper moves new audit entries to every sink.
type Shipper struct {
	Store    Store
	Sinks    []Sink
	Log      *slog.Logger
	Interval time.Duration // poll interval when idle (default 2s)
	Batch    int           // entries per write (default 200)
	MaxWait  time.Duration // longest backoff after failures (default 1m)
	Host     string        // recorded in each record (default os.Hostname)

	mu     sync.Mutex
	status map[string]*SinkStatus
	wake   chan struct{}
}

func (s *Shipper) defaults() {
	if s.Interval <= 0 {
		s.Interval = 2 * time.Second
	}
	if s.Batch <= 0 {
		s.Batch = 200
	}
	if s.MaxWait <= 0 {
		s.MaxWait = time.Minute
	}
	if s.Log == nil {
		s.Log = slog.New(slog.DiscardHandler)
	}
	if s.Host == "" {
		s.Host, _ = os.Hostname()
	}
	s.mu.Lock()
	if s.status == nil {
		s.status = map[string]*SinkStatus{}
		for _, k := range s.Sinks {
			s.status[k.Name()] = &SinkStatus{Name: k.Name(), Target: k.Target()}
		}
	}
	if s.wake == nil {
		s.wake = make(chan struct{}, 1)
	}
	s.mu.Unlock()
}

// Enabled reports whether any sink is configured.
func (s *Shipper) Enabled() bool { return s != nil && len(s.Sinks) > 0 }

// Notify asks the sinks to look for new entries now instead of at the next poll.
func (s *Shipper) Notify() {
	if s == nil {
		return
	}
	s.mu.Lock()
	w := s.wake
	s.mu.Unlock()
	if w != nil {
		select {
		case w <- struct{}{}:
		default:
		}
	}
}

// Run ships until ctx ends, one goroutine per sink.
func (s *Shipper) Run(ctx context.Context) {
	if !s.Enabled() {
		return
	}
	s.defaults()
	// Fan one wake-up channel out to every sink.
	wakes := make([]chan struct{}, len(s.Sinks))
	for i := range wakes {
		wakes[i] = make(chan struct{}, 1)
	}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-s.wake:
				for _, w := range wakes {
					select {
					case w <- struct{}{}:
					default:
					}
				}
			}
		}
	}()
	var wg sync.WaitGroup
	for i, k := range s.Sinks {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.runSink(ctx, k, wakes[i])
			_ = k.Close()
		}()
	}
	wg.Wait()
}

func (s *Shipper) runSink(ctx context.Context, k Sink, wakeCh <-chan struct{}) {
	backoff := time.Duration(0)
	for {
		more, err := s.ShipOnce(ctx, k)
		var wait time.Duration
		switch {
		case err != nil:
			_ = k.Close()
			backoff = min(max(2*backoff, time.Second), s.MaxWait)
			wait = backoff
		case more:
			backoff = 0
			continue
		default:
			backoff = 0
			wait = s.Interval
		}
		t := time.NewTimer(wait)
		wake := wakeCh
		if err != nil {
			wake = nil // keep the backoff after a failure
		}
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-wake:
			t.Stop()
		case <-t.C:
		}
	}
}

// ShipOnce sends the next batch to one sink. It returns true when more
// entries are waiting.
func (s *Shipper) ShipOnce(ctx context.Context, k Sink) (bool, error) {
	s.defaults()
	name := k.Name()
	key := CursorKey(k)
	lastID, lastHash, err := s.Store.AuditCursor(ctx, key)
	if err != nil {
		return false, s.fail(name, fmt.Errorf("read cursor: %w", err))
	}
	if r, ok := k.(Resumer); ok {
		id, h, found, err := r.LastShipped()
		if err != nil {
			return false, s.fail(name, fmt.Errorf("read sink position: %w", err))
		}
		if found && id > lastID {
			// The sink already holds entries the cursor missed (crash between
			// write and cursor update): move the cursor instead of repeating.
			s.Log.Info("audit export cursor moved to what the sink holds", "sink", name, "from", lastID, "to", id)
			lastID, lastHash = id, h
			if err := s.Store.SetAuditCursor(ctx, key, lastID, lastHash); err != nil {
				return false, s.fail(name, fmt.Errorf("write cursor: %w", err))
			}
		}
	}
	entries, err := s.Store.AuditAfter(ctx, lastID, s.Batch)
	if err != nil {
		return false, s.fail(name, fmt.Errorf("read audit log: %w", err))
	}
	if len(entries) == 0 {
		s.update(name, func(st *SinkStatus) { st.LastID, st.LastHash = lastID, lastHash })
		s.updateLag(ctx, name)
		return false, nil
	}

	recs := make([]Record, len(entries))
	order, err := s.Store.AuditChainAfter(ctx, lastID, lastHash)
	if err != nil {
		return false, s.fail(name, fmt.Errorf("read audit log: %w", err))
	}
	var broken int64
	for i, e := range entries {
		chain := "ok"
		if !order.Next(e) {
			chain = "broken"
			if broken == 0 {
				broken = e.ID
			}
		}
		recs[i] = Record{AuditEntry: e, Source: "pgforge", Host: s.Host, Chain: chain}
	}
	if broken != 0 {
		s.Log.Error("audit chain broken while exporting; entries are shipped marked chain=broken", "sink", name, "entry", broken)
	}

	n, werr := k.Write(ctx, recs)
	if n > len(recs) {
		n = len(recs)
	}
	if n > 0 {
		last := recs[n-1]
		if err := s.Store.SetAuditCursor(ctx, key, last.ID, last.Hash); err != nil {
			return false, s.fail(name, fmt.Errorf("write cursor: %w", err))
		}
		s.update(name, func(st *SinkStatus) {
			st.LastID, st.LastHash = last.ID, last.Hash
			st.LastShippedAt = time.Now().UTC()
			st.Shipped += int64(n)
			if broken != 0 && broken <= last.ID && st.ChainBrokenAt == 0 {
				st.ChainBrokenAt = broken
			}
		})
	}
	if werr != nil {
		return false, s.fail(name, werr)
	}
	s.update(name, func(st *SinkStatus) { st.Failures = 0 })
	s.updateLag(ctx, name)
	return len(entries) == s.Batch, nil
}

func (s *Shipper) fail(name string, err error) error {
	s.update(name, func(st *SinkStatus) {
		st.Failures++
		st.LastError = err.Error()
		st.LastErrorAt = time.Now().UTC()
	})
	s.Log.Warn("audit export failed", "sink", name, "err", err)
	return err
}

func (s *Shipper) update(name string, f func(*SinkStatus)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.status[name]
	if st == nil {
		st = &SinkStatus{Name: name}
		s.status[name] = st
	}
	f(st)
}

func (s *Shipper) updateLag(ctx context.Context, name string) {
	head, _, err := s.Store.AuditHead(ctx)
	if err != nil {
		return
	}
	s.update(name, func(st *SinkStatus) { st.Lag = max(head-st.LastID, 0) })
}

// Status returns the state of every sink, with the lag computed now.
func (s *Shipper) Status(ctx context.Context) []SinkStatus {
	if !s.Enabled() {
		return nil
	}
	s.defaults()
	head, _, _ := s.Store.AuditHead(ctx)
	out := make([]SinkStatus, 0, len(s.Sinks))
	for _, k := range s.Sinks {
		s.mu.Lock()
		st := *s.status[k.Name()]
		s.mu.Unlock()
		if st.LastID == 0 && st.LastShippedAt.IsZero() {
			// Not polled yet: read the stored cursor.
			if id, h, err := s.Store.AuditCursor(ctx, CursorKey(k)); err == nil {
				st.LastID, st.LastHash = id, h
			}
		}
		st.Lag = max(head-st.LastID, 0)
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// marshal is the JSON form of a record (one line, no trailing newline).
func (r Record) marshal() ([]byte, error) {
	b, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	return b, nil
}
