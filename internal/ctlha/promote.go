package ctlha

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/ctlbackup"
	"github.com/nos486/pgforge/internal/store"
)

// Checklist is what the operator confirms before a promotion.
type Checklist struct {
	// OldStopped: the active controller is stopped, unreachable from the
	// nodes, or demoted by this promotion. Two active controllers would
	// both drive the agents until the epoch fences the older one.
	OldStopped bool `json:"old_stopped"`
	// AddressMoved: the controller's name or address (the panel URL, the
	// registry name the nodes pull from, the NTP source) is moved to this
	// host, or will be right after the promotion.
	AddressMoved bool `json:"address_moved"`
	// LossAccepted: changes made on the old controller after the newest
	// archive are lost (unless the old controller is demoted and a final
	// archive is taken, which loses nothing).
	LossAccepted bool `json:"loss_accepted"`
}

// Missing lists the unconfirmed items.
func (c Checklist) Missing() []string {
	var out []string
	if !c.OldStopped {
		out = append(out, "the old controller is stopped, unreachable or demoted (-confirm-old-stopped)")
	}
	if !c.AddressMoved {
		out = append(out, "the controller name/address is moved to this host (-confirm-address-moved)")
	}
	if !c.LossAccepted {
		out = append(out, "changes after the newest archive may be lost (-confirm-loss)")
	}
	return out
}

// PromoteOptions controls a promotion.
type PromoteOptions struct {
	Checklist Checklist
	Reason    string
	Actor     string
	// ConfigDir receives the archived controller config (compat.yaml,
	// catalogs); empty skips it.
	ConfigDir string
	// SkipDemote does not try to demote the old controller and take a
	// final archive (it is known to be gone).
	SkipDemote bool
	// Interrupt takes over while the old controller runs an operation.
	Interrupt bool
	// DryRun checks everything and stops before changing files.
	DryRun bool
}

// PromoteResult reports a promotion.
type PromoteResult struct {
	Epoch          int64  `json:"epoch"`
	Demoted        bool   `json:"demoted"`
	DemoteError    string `json:"demote_error,omitempty"`
	FinalSync      bool   `json:"final_sync"`
	FinalSyncError string `json:"final_sync_error,omitempty"`
	Archive        string `json:"archive"`
	ArchiveCreated string `json:"archive_created"`
	LossWindow     string `json:"loss_window"`
	MovedAside     string `json:"moved_aside,omitempty"`
	// Unusable are newer archives of this standby that do not restore.
	Unusable []string                 `json:"unusable,omitempty"`
	Restore  *ctlbackup.RestoreResult `json:"restore,omitempty"`
	DryRun   bool                     `json:"dry_run,omitempty"`
}

// ErrWorking means that the old controller runs an operation, which a takeover
// would cut off.
var ErrWorking = errors.New("the old controller is in the middle of an operation")

// Demote asks the active controller to fence itself in favour of epoch.
func (s *Standby) Demote(ctx context.Context, epoch int64, reason string, interrupt bool) error {
	resp, err := s.post(ctx, "/api/v1/controller/demote", DemoteRequest{Standby: s.Role.Name, Epoch: epoch, Reason: reason, Interrupt: interrupt})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == 409 {
		var e struct {
			Error   string   `json:"error"`
			Running []string `json:"running"`
		}
		if b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16)); json.Unmarshal(b, &e) == nil {
			if len(e.Running) > 0 {
				return fmt.Errorf("%w: %s", ErrWorking, strings.Join(e.Running, "; "))
			}
			return errors.New(e.Error)
		}
	}
	if resp.StatusCode != 200 {
		return httpError(resp)
	}
	return nil
}

// Promote turns this standby into the active controller: optionally
// demote the old one and take a final archive, restore the newest
// verified archive, raise the epoch and record it in the audit log. The
// controller process (pgforge serve) restarts itself as active when it
// sees the new role file.
func (s *Standby) Promote(ctx context.Context, o PromoteOptions) (*PromoteResult, error) {
	if m := o.Checklist.Missing(); len(m) > 0 {
		return nil, fmt.Errorf("confirm the promotion checklist first:\n  - %s", strings.Join(m, "\n  - "))
	}
	if strings.TrimSpace(o.Reason) == "" {
		return nil, errors.New("a reason is required")
	}
	if o.Actor == "" {
		o.Actor = "cli"
	}
	unlock, err := lock(s.DataDir)
	if err != nil {
		return nil, err
	}
	defer unlock()
	if r, err := LoadRole(s.DataDir); err != nil {
		return nil, err
	} else if r.Role != RoleStandby {
		return nil, fmt.Errorf("this controller is already %s", r.Role)
	}
	if _, err := os.Stat(filepath.Join(s.DataDir, "pgforge.db")); err == nil {
		return nil, fmt.Errorf("%s already holds a controller database; a standby must not", s.DataDir)
	}
	st, _ := LoadState(s.DataDir)
	res := &PromoteResult{Epoch: max(s.Role.Epoch, st.PrimaryEpoch) + 1, DryRun: o.DryRun}

	// The old controller goes read-only below. Prove first that this one can
	// take over with what it holds already.
	rd := filepath.Join(s.DataDir, ReplicaDir)
	names, err := Archives(rd)
	if err != nil {
		return nil, err
	}
	if len(names) == 0 && !o.SkipDemote && !o.DryRun {
		sctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
		_, err := s.syncLocked(sctx)
		cancel()
		if err != nil {
			return nil, fmt.Errorf("this standby holds no verified archive yet, and none can be fetched: %w", err)
		}
		if names, err = Archives(rd); err != nil {
			return nil, err
		}
	}
	if len(names) == 0 {
		return nil, errors.New("this standby holds no verified archive yet; nothing to promote")
	}
	staging := filepath.Join(s.DataDir, "pre-promote-staging")
	newest := slices.Clone(names)
	slices.Reverse(newest)
	proven, c, err := s.stage(ctx, staging, newest, ctlbackup.RestoreOptions{})
	_ = os.RemoveAll(staging)
	if err != nil {
		return nil, fmt.Errorf("no archive here restores, so nothing was changed: %w", err)
	}
	if proven.Name != newest[0] {
		res.Unusable = newest[:slices.Index(newest, proven.Name)]
	}

	if !o.SkipDemote && !o.DryRun {
		dctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err := s.Demote(dctx, res.Epoch, o.Reason, o.Interrupt)
		cancel()
		if errors.Is(err, ErrWorking) {
			return nil, fmt.Errorf("nothing was changed: %w. Wait until it is done or stop it there, or take over anyway with -interrupt", err)
		}
		if err != nil {
			res.DemoteError = err.Error()
		} else {
			res.Demoted = true
			sctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
			if _, err := s.syncLocked(sctx); err != nil {
				res.FinalSyncError = err.Error()
			} else {
				res.FinalSync = true
			}
			cancel()
		}
	}

	if o.DryRun {
		res.Archive, res.ArchiveCreated = proven.Name, c.CreatedAt
		res.LossWindow = "changes made on the old controller after " + c.CreatedAt
		return res, nil
	}

	// Restore into a staging folder, then move it in: the state directory
	// may be a mount point and keeps the standby's own files. Should the
	// archive of a moment ago not restore, the proven one does.
	try := []string{proven.Name}
	if names, err := Archives(rd); err == nil && len(names) > 0 && names[len(names)-1] != proven.Name {
		try = []string{names[len(names)-1], proven.Name}
	}
	used, c, err := s.stage(ctx, staging, try, ctlbackup.RestoreOptions{ConfigDir: o.ConfigDir, Actor: o.Actor})
	if err != nil {
		_ = os.RemoveAll(staging)
		return nil, err
	}
	res.Archive, res.ArchiveCreated, res.Restore = used.Name, c.CreatedAt, used.Result
	if res.FinalSync && used.Name == try[0] {
		res.LossWindow = "none: the old controller was demoted before the final archive"
	} else {
		res.LossWindow = "changes made on the old controller after " + c.CreatedAt
	}
	ents, err := os.ReadDir(staging)
	if err != nil {
		return nil, err
	}
	// The database last: until it is there, a second attempt starts over.
	slices.SortStableFunc(ents, func(a, b os.DirEntry) int {
		return cmp.Compare(strings.Count(a.Name(), "pgforge.db"), strings.Count(b.Name(), "pgforge.db"))
	})
	aside := ""
	for _, e := range ents {
		if e.Name() == RoleFile { // the old controller's; this one writes its own below
			continue
		}
		dst := filepath.Join(s.DataDir, e.Name())
		if _, err := os.Lstat(dst); err == nil {
			if aside == "" {
				aside = filepath.Join(s.DataDir, "pre-promote-"+time.Now().UTC().Format("20060102T150405Z"))
				if err := os.Mkdir(aside, 0o700); err != nil {
					return nil, err
				}
				res.MovedAside = aside
			}
			if err := os.Rename(dst, filepath.Join(aside, e.Name())); err != nil {
				return nil, err
			}
		}
		if err := os.Rename(filepath.Join(staging, e.Name()), dst); err != nil {
			return nil, fmt.Errorf("moving the restored %s in: %w", e.Name(), err)
		}
	}
	_ = os.RemoveAll(staging)

	r := s.Role
	r.Role = RoleActive
	r.Epoch = res.Epoch
	r.PromotedAt = time.Now().UTC().Format(time.RFC3339)
	r.PromotedFrom = s.Role.Primary
	r.Hold = "took over from another controller"
	r.Primary, r.CACert, r.RegistrySource, r.RegistryTarget = "", "", "", ""
	r.Unrecorded = &Promotion{Actor: o.Actor, Detail: fmt.Sprintf("epoch %d, standby %s, archive created %s, old controller %s demoted=%t final_archive=%t: %s",
		res.Epoch, s.Role.Name, c.CreatedAt, s.Role.Primary, res.Demoted, res.FinalSync, o.Reason)}
	stx, err := store.Open(s.DataDir)
	switch {
	case err == nil:
		err = r.record(ctx, stx)
		stx.Close()
		if err != nil {
			return nil, err
		}
	case errors.Is(err, store.ErrSealed): // recorded when the passphrase opens the store
	default:
		return nil, fmt.Errorf("the promoted state does not open: %w", err)
	}
	if err := SaveRole(s.DataDir, r); err != nil {
		return nil, err
	}
	// The replication token belongs to the old controller and is useless now.
	_ = os.Remove(filepath.Join(s.DataDir, TokenFile))
	s.Role = r
	return res, nil
}

// staged is an archive that was restored into a folder.
type staged struct {
	Name   string
	Result *ctlbackup.RestoreResult
}

// stage restores the first of the named archives that is whole into dir.
func (s *Standby) stage(ctx context.Context, dir string, names []string, o ctlbackup.RestoreOptions) (staged, *ctlbackup.Manifest, error) {
	var errs []error
	for _, n := range names {
		_ = os.RemoveAll(dir)
		sealed, err := os.ReadFile(filepath.Join(s.DataDir, ReplicaDir, n))
		if err == nil {
			o.DataDir = dir
			var r *ctlbackup.RestoreResult
			if r, err = ctlbackup.Restore(ctx, sealed, ctlbackup.Key{Recovery: s.Key}, o); err == nil {
				return staged{n, r}, &r.Manifest, nil
			}
		}
		errs = append(errs, fmt.Errorf("%s: %w", n, err))
	}
	return staged{}, nil, errors.Join(errs...)
}

// Promotion is what the audit log says about a promotion.
type Promotion struct {
	Actor  string `json:"actor"`
	Detail string `json:"detail"`
}

// record writes the promotion into the store and takes this controller off
// the list of standbys.
func (r *Role) record(ctx context.Context, st *store.Store) error {
	p := r.Unrecorded
	if p == nil {
		return nil
	}
	if err := errors.Join(st.Audit(ctx, p.Actor, "controller.promote", r.Name, p.Detail), unregister(ctx, st, r.Name, p.Actor)); err != nil {
		return err
	}
	r.Unrecorded = nil
	return nil
}

// RecordPromotion writes down a promotion that found the store sealed. The
// controller calls it when it has opened the store.
func RecordPromotion(ctx context.Context, dir string, st *store.Store) error {
	r, err := LoadRole(dir)
	if err != nil || r.Unrecorded == nil {
		return err
	}
	if err := r.record(ctx, st); err != nil {
		return err
	}
	return SaveRole(dir, r)
}

// StandbysSetting is the store setting that lists the registered standbys.
const StandbysSetting = "controller_standbys"

// unregister takes the promoted controller off the restored list of
// standbys: it would be reported as a standby that no longer pulls.
func unregister(ctx context.Context, st *store.Store, name, actor string) error {
	v, err := st.Setting(ctx, StandbysSetting)
	if err != nil || v == "" {
		return err
	}
	var l []map[string]any
	if err := json.Unmarshal([]byte(v), &l); err != nil {
		return err
	}
	l = slices.DeleteFunc(l, func(e map[string]any) bool { return e["name"] == name })
	b, err := json.Marshal(l)
	if err != nil {
		return err
	}
	return st.PutSetting(ctx, StandbysSetting, string(b), actor)
}
