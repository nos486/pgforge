package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/store"
)

// HoldOperations stops every unfinished operation of the store from going on
// by itself. A controller calls it once after a restore from a backup, a
// takeover or a return from being fenced: its state is older than the
// servers, and what was unfinished then may be finished, undone or dangerous
// now. A person looks at the servers and continues or drops each one.
func (s *Server) HoldOperations(ctx context.Context, cause string) error {
	why := "PGForge does not go on with this by itself: this controller " + cause + ", and its record may be older than the servers. " +
		"See what the servers do now, then continue it or drop it"
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, row := range rows {
		held, err := s.holdCluster(ctx, row.Name, why)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", row.Name, err))
		}
		if len(held) > 0 {
			s.Log.Warn("unfinished operations wait for a person", "cluster", row.Name, "operations", strings.Join(held, ", "), "why", "this controller "+cause)
			_ = s.Store.Audit(ctx, "controller", "operations.hold", row.Name, "this controller "+cause+": "+strings.Join(held, ", "))
		}
	}
	return errors.Join(errs...)
}

func (s *Server) holdCluster(ctx context.Context, name, why string) (held []string, err error) {
	var errs []error
	note := func(what string, err error) {
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", what, err))
			return
		}
		held = append(held, what)
	}

	run, err := s.inPlaceState(ctx, name)
	if err != nil {
		errs = append(errs, err)
	} else if run != nil && run.Error == "" {
		run.Error = why
		note("in-place restore", s.putInPlace(ctx, run))
	}

	up, err := s.upgradeState(ctx, name)
	if err != nil {
		errs = append(errs, err)
	} else if up.open() && up.Error == "" {
		up.Error = why
		note("major upgrade", s.putUpgradeState(ctx, name, "controller", up))
	}

	moves, err := s.moves(ctx, name)
	if err != nil {
		errs = append(errs, err)
	}
	for _, db := range slices.Sorted(maps.Keys(moves)) {
		m := moves[db]
		if !m.active() || m.Held {
			continue
		}
		m.Held, m.Error = true, why
		if m.Phase == moveCopy {
			m.Stopped = true
		}
		note("move of database "+db, s.putMove(ctx, name, db, m))
	}

	src, err := s.migrationSources(ctx, name)
	if err != nil {
		errs = append(errs, err)
	}
	for _, source := range slices.Sorted(maps.Keys(src)) {
		run, err := s.migrationRunOf(ctx, name, source)
		if err != nil {
			errs = append(errs, err)
		} else if run != nil && run.Want == "run" {
			run.Want, run.Error = "stop", why
			note("migration from "+source, s.putMigrationRun(ctx, name, source, "controller", run))
		}
	}

	ops, err := s.Store.Scheduled(ctx, name, true)
	if err != nil {
		errs = append(errs, err)
	}
	for _, op := range ops {
		note("scheduled "+op.Kind, s.Store.SetScheduled(ctx, op.ID, store.OpCancelled, "", why, "controller"))
	}

	if x, err := s.supersededBy(ctx, name); err != nil {
		errs = append(errs, err)
	} else if x != nil && !x.Held {
		x.Held = true
		note("stop of the replaced site", s.putSuperseded(ctx, name, x))
	}

	if x, err := s.siteChangeOf(ctx, name); err != nil {
		errs = append(errs, err)
	} else if x != nil && !x.Held {
		x.Held = true
		note("role change with the DR site", s.putSiteChange(ctx, x))
	}

	late, err := s.late(ctx, name)
	if err != nil {
		errs = append(errs, err)
	} else if late != nil && !late.Held {
		late.Held, late.Error, late.Next = true, "", time.Time{}
		note("servers left for later", s.setLate(ctx, name, late))
	}

	pending, _, err := s.pendingRotations(ctx, name)
	if err != nil {
		errs = append(errs, err)
	} else if len(pending) > 0 {
		note("change of password "+pending[0].Name, s.setRotationRetry(ctx, name, rotationRetry{Held: true}))
	}
	return held, errors.Join(errs...)
}
