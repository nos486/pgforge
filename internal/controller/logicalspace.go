package controller

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/pgcopy"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// A restore of a table or database writes into the live cluster: every
// database server gets the rows. A full disk stops the cluster, so the space
// is checked before the start and watched until the end.

const (
	// restoreSpareMB stays free on every database server after the restore.
	restoreSpareMB = 10 << 10
	// restoreStopMB ends a running restore.
	restoreStopMB = 5 << 10
	// restoreSpaceEvery is how often the servers are asked.
	restoreSpaceEvery = 30 * time.Second
)

// restoreSizeMB is what the restore adds to every database server.
func restoreSizeMB(b *agent.LogicalBackupInfo, tables []pgcopy.Rel, overwrite bool) int64 {
	n := b.SourceBytes
	if b.Level == agent.LevelTable && len(tables) > 0 {
		n = 0
		for _, t := range b.Tables {
			if slices.Contains(tables, t.Rel) {
				n += t.Size
			}
		}
	}
	if overwrite { // the restored copy, and the same rows again inside the live table
		n *= 2
	}
	return n >> 20
}

// dbFree is the free space of the database servers that answer. A server that
// is down cannot be asked, and does not take the rows now either.
func (lc *logicalCtx) dbFree(ctx context.Context) map[string]int64 {
	out := map[string]int64{}
	for _, sv := range lc.c.With(spec.RoleDB) {
		n := lc.conn.Nodes[sv.Name]
		if n == nil {
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, logicalReadTimeout)
		f, err := n.Facts(cctx)
		cancel()
		if err == nil && f.AppFreeMB > 0 {
			out[sv.Name] = f.AppFreeMB
		}
	}
	return out
}

// noRoom names the servers with less than need free.
func noRoom(free map[string]int64, need int64) string {
	var out []string
	for n, mb := range free {
		if mb < need {
			out = append(out, fmt.Sprintf("%s has %s free", n, gib(uint64(mb)<<20)))
		}
	}
	slices.Sort(out)
	return strings.Join(out, ", ")
}

// restoreFits refuses a restore that a database server has no space for.
func (lc *logicalCtx) restoreFits(ctx context.Context, ag logicalAgent, r agent.LogicalRestoreRequest) error {
	list, err := ag.LogicalList(ctx)
	if err != nil {
		return err
	}
	i := slices.IndexFunc(list, func(b agent.LogicalBackupInfo) bool { return b.ID == r.ID })
	if i < 0 {
		return fmt.Errorf("there is no backup %s on this server", r.ID)
	}
	need := restoreSizeMB(&list[i], r.Tables, r.Overwrite)
	if low := noRoom(lc.dbFree(ctx), need+restoreSpareMB); low != "" {
		return fmt.Errorf("not enough disk space: the restore writes about %s to every database server and %s must stay free, but %s", gib(uint64(need)<<20), gib(restoreSpareMB<<20), low)
	}
	return nil
}

// watchSpace stops a running restore before it fills a disk.
func (lc *logicalCtx) watchSpace(ctx context.Context, ag logicalAgent, every time.Duration, ev func(orchestrator.Event)) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
		low := noRoom(lc.dbFree(ctx), restoreStopMB)
		if low == "" {
			continue
		}
		if err := ag.LogicalCancel(ctx); err != nil {
			continue // asked again in the next round
		}
		ev(orchestrator.Event{Stage: "disk space", Status: orchestrator.Failed, Detail: "the restore is being stopped before a disk is full: " + low})
		return
	}
}

// restoreBrake is what the agent needs to know beyond its own defaults. Older
// agents do not know the field, so it is only set when it differs.
func restoreBrake(c *spec.Cluster) *agent.LogicalBrake {
	b := &agent.LogicalBrake{}
	if n, err := render.ParseSize(c.Backup.PushQueueMax); err == nil && n > 0 && n != 20<<30 {
		b.QueueMax = n
	}
	for _, sv := range c.With(spec.RoleDB) {
		if sv.WeakNetwork {
			b.IgnoreSlots = append(b.IgnoreSlots, slotName(sv.Name))
		}
	}
	if b.QueueMax == 0 && b.IgnoreSlots == nil {
		return nil
	}
	return b
}
