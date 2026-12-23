package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
)

// Data lifetime of a hypertable: compress after some time, delete after a
// longer time. Nothing is on by default. Deleting is final, so the request
// repeats the chunks of the preview and the job deletes those or nothing.

type lifetimeNode interface {
	LifetimePreview(ctx context.Context, req agent.LifetimeRequest) (*agent.LifetimePreview, error)
	SetLifetime(ctx context.Context, req agent.LifetimeRequest) error
	DropChunks(ctx context.Context, req agent.DropChunksRequest) error
	Replicas(ctx context.Context) ([]agent.ReplicaState, error)
}

// LifetimeBody is a lifetime with the deletion its author saw and accepts.
type LifetimeBody struct {
	agent.LifetimeRequest
	// Drop are the chunk names of the preview; empty when it deletes nothing.
	Drop []string `json:"drop"`
	// Confirm repeats the table's name when DropAfter is set.
	Confirm string `json:"confirm"`
}

const (
	// dropBatch is how many chunks one transaction drops: each takes several
	// locks, and a policy's first run would take them all at once.
	dropBatch = 20
	// dropLag is how far a replica may fall behind before the next batch waits.
	dropLag = 1 << 30
)

// lifetimeWait is how long the job waits for a lagging replica.
var lifetimeWait = 15 * time.Minute

func lifetimeFourEyes(s *Server, r *http.Request, body []byte) (bool, string) {
	var b LifetimeBody
	if json.Unmarshal(body, &b) != nil || b.DropAfter == "" {
		return false, ""
	}
	return true, fmt.Sprintf("delete data older than %s from %s.%s in database %s of %s, now (%d chunks) and from now on",
		b.DropAfter, b.Schema, b.Table, b.Database, r.PathValue("name"), len(b.Drop))
}

func (s *Server) lifetimeOn(r *http.Request) (lifetimeNode, error) {
	c, _, err := s.currentSpec(r)
	if err != nil {
		return nil, err
	}
	name, node, _, err := s.primaryNode(r.Context(), c)
	if err != nil {
		return nil, err
	}
	n, ok := node.(lifetimeNode)
	if !ok {
		return nil, fmt.Errorf("the agent of the primary %s cannot set a data lifetime; update it", name)
	}
	return n, nil
}

func decodeLifetime(w http.ResponseWriter, r *http.Request, v any) error {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)) // thousands of chunk names
	dec.DisallowUnknownFields()
	return dec.Decode(v)
}

func (s *Server) lifetimePreview(w http.ResponseWriter, r *http.Request) {
	var req agent.LifetimeRequest
	err := decodeLifetime(w, r, &req)
	if err == nil {
		err = req.Check()
	}
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	n, err := s.lifetimeOn(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	p, err := n.LifetimePreview(r.Context(), req)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

// agreedDrops returns the chunks of the fresh preview that the author
// accepted. Chunks that only became old enough since then are left to the
// policy; any other difference is refused.
func agreedDrops(now []agent.LifetimeChunk, accepted []string) ([]agent.LifetimeChunk, error) {
	changed := errors.New("the data that would be deleted changed since the preview; nothing was done, preview it again")
	var out []agent.LifetimeChunk
	var end time.Time
	for _, c := range now {
		if slices.Contains(accepted, c.Name) {
			out = append(out, c)
			end = c.To
		}
	}
	if len(out) != len(accepted) {
		return nil, changed
	}
	for _, c := range now {
		if !slices.Contains(accepted, c.Name) && (len(accepted) == 0 || !c.To.After(end)) {
			return nil, changed
		}
	}
	return out, nil
}

// dropBatches splits chunks (ordered by their end) without separating
// chunks that share an end: drop_chunks cuts by time.
func dropBatches(chunks []agent.LifetimeChunk, size int) [][]agent.LifetimeChunk {
	var out [][]agent.LifetimeChunk
	for len(chunks) > 0 {
		n := min(size, len(chunks))
		for n < len(chunks) && chunks[n].To.Equal(chunks[n-1].To) {
			n++
		}
		out = append(out, chunks[:n])
		chunks = chunks[n:]
	}
	return out
}

func (s *Server) setLifetime(w http.ResponseWriter, r *http.Request) {
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	var b LifetimeBody
	err := decodeLifetime(w, r, &b)
	if err == nil {
		err = b.Check()
	}
	switch {
	case err != nil:
	case reason == "":
		err = errors.New("X-PGForge-Reason is required")
	case b.DropAfter != "" && b.Confirm != b.Table:
		err = fmt.Errorf("deleting data needs confirm to repeat the table's name, %s", b.Table)
	}
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	n, err := s.lifetimeOn(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	p, err := n.LifetimePreview(r.Context(), b.LifetimeRequest)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	if p.Blocked {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": "this lifetime cannot be set: see findings", "findings": p.Findings})
		return
	}
	drops, err := agreedDrops(p.Drop, b.Drop)
	if err != nil {
		writeErr(w, http.StatusConflict, err)
		return
	}
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	table := b.Schema + "." + b.Table + " in " + b.Database
	who := actor(r)
	s.startJob(w, r, "timescaledb.lifetime", c.Name, version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		primary, node, _, err := s.primaryNode(ctx, c)
		if err != nil {
			return "", err
		}
		ev := func(stage string, st orchestrator.Status, format string, a ...any) {
			emit(orchestrator.Event{Stage: stage, Node: primary, Status: st, Detail: fmt.Sprintf(format, a...)})
		}
		fail := func(stage string, err error) (string, error) {
			ev(stage, orchestrator.Failed, "%v", err)
			return primary, err
		}
		n, ok := node.(lifetimeNode)
		if !ok {
			return fail("lifetime", fmt.Errorf("the agent of the primary %s cannot set a data lifetime", primary))
		}
		if len(drops) > 0 {
			if rp, ok := node.(interface {
				RestorePoint(ctx context.Context, name string) (string, error)
			}); ok {
				name := "before_delete_" + time.Now().UTC().Format("20060102_150405")
				if _, err := s.makeRestorePoint(ctx, rp, c.Name, name, who); err != nil {
					return fail("restore-point", err)
				}
				ev("restore-point", orchestrator.OK, "%s", name)
			}
		}
		done, freed := 0, int64(0)
		for _, batch := range dropBatches(drops, dropBatch) {
			if err := s.waitReplicas(ctx, c, n, ev); err != nil {
				return fail("delete", fmt.Errorf("%w; %d of %d chunks are deleted and no policy is set", err, done, len(drops)))
			}
			req := agent.DropChunksRequest{Database: b.Database, Schema: b.Schema, Table: b.Table, Before: batch[len(batch)-1].To}
			for _, x := range batch {
				req.Chunks = append(req.Chunks, x.Name)
				freed += x.Bytes
			}
			say := func(st orchestrator.Status, f string, a ...any) { ev("delete", st, f, a...) }
			if err := retryLock(ctx, "the table", say, func() error { return n.DropChunks(ctx, req) }); err != nil {
				return fail("delete", fmt.Errorf("%w; %d of %d chunks are deleted and no policy is set", err, done, len(drops)))
			}
			done += len(batch)
			ev("delete", orchestrator.OK, "%d of %d chunks of %s deleted, up to %s", done, len(drops), table, req.Before.UTC().Format("2006-01-02 15:04 MST"))
		}
		if err := n.SetLifetime(ctx, b.LifetimeRequest); err != nil {
			return fail("policies", err)
		}
		say := func(v string) string {
			if v == "" {
				return "never"
			}
			return "after " + v
		}
		ev("policies", orchestrator.OK, "%s: compress %s, delete %s", table, say(b.CompressAfter), say(b.DropAfter))
		_ = s.Store.Audit(ctx, "job", "timescaledb.lifetime", c.Name, fmt.Sprintf("%s: compress %s, delete %s; %d chunks (%d bytes) deleted: %s",
			table, say(b.CompressAfter), say(b.DropAfter), done, freed, reason))
		return primary, nil
	})
}

// waitReplicas holds the next batch back while a standby is far behind. It
// does not wait for one marked weak_network: that one is expected to fall
// behind, and the WAL limit protects the primary from it. Nor for others that
// read WAL, a DR site or a logical subscriber: deleting chunks writes little.
func (s *Server) waitReplicas(ctx context.Context, c *spec.Cluster, n lifetimeNode, ev func(string, orchestrator.Status, string, ...any)) error {
	deadline := time.Now().Add(lifetimeWait)
	said := false
	for {
		rs, err := n.Replicas(ctx)
		if err != nil {
			return err
		}
		behind := ""
		for _, r := range rs {
			if sv, ok := c.Server(r.Name); ok && !sv.WeakNetwork && !r.Slot && r.LagBytes > dropLag {
				behind = r.Name
			}
		}
		if behind == "" {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("replica %s stayed more than 1 GiB behind for %s", behind, lifetimeWait)
		}
		if !said {
			ev("delete", orchestrator.Started, "waiting for replica %s to catch up", behind)
			said = true
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(s.pitrPoll()):
		}
	}
}

func weakReplica(c *spec.Cluster, name string) bool {
	return slices.ContainsFunc(c.Servers, func(sv spec.Server) bool { return sv.WeakNetwork && sv.Name == name })
}
