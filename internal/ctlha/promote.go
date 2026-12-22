package ctlha

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	// DryRun checks everything and stops before changing files.
	DryRun bool
}

// PromoteResult reports a promotion.
type PromoteResult struct {
	Epoch          int64                    `json:"epoch"`
	Demoted        bool                     `json:"demoted"`
	DemoteError    string                   `json:"demote_error,omitempty"`
	FinalSync      bool                     `json:"final_sync"`
	FinalSyncError string                   `json:"final_sync_error,omitempty"`
	Archive        string                   `json:"archive"`
	ArchiveCreated string                   `json:"archive_created"`
	LossWindow     string                   `json:"loss_window"`
	MovedAside     string                   `json:"moved_aside,omitempty"`
	Restore        *ctlbackup.RestoreResult `json:"restore,omitempty"`
	DryRun         bool                     `json:"dry_run,omitempty"`
}

// Demote asks the active controller to fence itself in favour of epoch.
func (s *Standby) Demote(ctx context.Context, epoch int64, reason string) error {
	resp, err := s.post(ctx, "/api/v1/controller/demote", DemoteRequest{Standby: s.Role.Name, Epoch: epoch, Reason: reason})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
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

	if !o.SkipDemote && !o.DryRun {
		dctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err := s.Demote(dctx, res.Epoch, o.Reason)
		cancel()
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

	rd := filepath.Join(s.DataDir, ReplicaDir)
	names, err := Archives(rd)
	if err != nil {
		return nil, err
	}
	if len(names) == 0 {
		return nil, errors.New("this standby holds no verified archive yet; nothing to promote")
	}
	newest := names[len(names)-1]
	sealed, err := os.ReadFile(filepath.Join(rd, newest))
	if err != nil {
		return nil, err
	}
	c, err := ctlbackup.Read(sealed, ctlbackup.Key{Recovery: s.Key})
	if err != nil {
		return nil, fmt.Errorf("%s: %w", newest, err)
	}
	res.Archive, res.ArchiveCreated = newest, c.Manifest.CreatedAt
	if res.FinalSync {
		res.LossWindow = "none: the old controller was demoted before the final archive"
	} else {
		res.LossWindow = "changes made on the old controller after " + c.Manifest.CreatedAt
	}
	if o.DryRun {
		return res, nil
	}

	// Restore into a staging folder, then move it in: the state directory
	// may be a mount point and keeps the standby's own files.
	staging := filepath.Join(s.DataDir, "pre-promote-staging")
	_ = os.RemoveAll(staging)
	rr, err := ctlbackup.Restore(ctx, sealed, ctlbackup.Key{Recovery: s.Key}, ctlbackup.RestoreOptions{
		DataDir: staging, ConfigDir: o.ConfigDir, Actor: o.Actor})
	if err != nil {
		_ = os.RemoveAll(staging)
		return nil, err
	}
	res.Restore = rr
	ents, err := os.ReadDir(staging)
	if err != nil {
		return nil, err
	}
	aside := ""
	for _, e := range ents {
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
	_ = os.Remove(staging)

	stx, err := store.Open(s.DataDir)
	if err != nil {
		return nil, fmt.Errorf("the promoted state does not open: %w", err)
	}
	detail := fmt.Sprintf("epoch %d, standby %s, archive created %s, old controller %s demoted=%t final_archive=%t: %s",
		res.Epoch, s.Role.Name, c.Manifest.CreatedAt, s.Role.Primary, res.Demoted, res.FinalSync, o.Reason)
	err = errors.Join(stx.Audit(ctx, o.Actor, "controller.promote", s.Role.Name, detail),
		unregister(ctx, stx, s.Role.Name, o.Actor))
	stx.Close()
	if err != nil {
		return nil, err
	}

	r := s.Role
	r.Role = RoleActive
	r.Epoch = res.Epoch
	r.PromotedAt = time.Now().UTC().Format(time.RFC3339)
	r.PromotedFrom = s.Role.Primary
	r.Primary, r.CACert, r.RegistrySource, r.RegistryTarget = "", "", "", ""
	if err := SaveRole(s.DataDir, r); err != nil {
		return nil, err
	}
	// The replication token belongs to the old controller and is useless now.
	_ = os.Remove(filepath.Join(s.DataDir, TokenFile))
	s.Role = r
	return res, nil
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
