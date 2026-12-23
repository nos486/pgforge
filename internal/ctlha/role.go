// Package ctlha is the controller standby (plan §11.15 "improvement", §13b.5):
// a warm standby controller that keeps an encrypted, verified copy of the
// active controller's state (the SQLite snapshot, master and signing keys,
// CA, config) and a mirror of its image registry, and a manual promotion
// with a checklist that fences the old controller.
//
// The state of a controller host is one JSON file in its state directory
// (controller-role.json): its role (active, standby or fenced) and its
// epoch. Promotion raises the epoch; agents refuse calls from a lower one
// (agent.EpochGuard), so a demoted controller cannot drive the nodes again.
package ctlha

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

// Roles of a controller host.
const (
	RoleActive  = "active"
	RoleStandby = "standby"
	RoleFenced  = "fenced"
)

// Files in the state directory.
const (
	RoleFile  = "controller-role.json"
	KeyFile   = "standby.key"   // the standby's private X25519 key (0600)
	PubFile   = "standby.pub"   // its public half, registered on the active controller
	TokenFile = "standby.token" // the replication token the standby authenticates with (0600)
	// RegistrationFile is what the active controller registers (no secret).
	RegistrationFile = "standby-registration.json"
	StateFile        = "standby-state.json"
	ReplicaDir       = "replica"
	lockFile         = "standby.lock"
)

// Role is the controller-role.json file.
type Role struct {
	Role string `json:"role"`
	// Epoch is raised by one at every promotion; agents follow the highest.
	Epoch int64 `json:"epoch"`
	// Name of this controller (a standby is registered under it).
	Name string `json:"name,omitempty"`

	// Standby only: the active controller and the CA that signs its panel
	// and registry certificates (PEM), and the registries to mirror.
	Primary        string `json:"primary,omitempty"`
	CACert         string `json:"ca_cert,omitempty"`
	RegistrySource string `json:"registry_source,omitempty"`
	RegistryTarget string `json:"registry_target,omitempty"`

	PromotedAt   string `json:"promoted_at,omitempty"`
	PromotedFrom string `json:"promoted_from,omitempty"`
	FencedAt     string `json:"fenced_at,omitempty"`
	FencedBy     int64  `json:"fenced_by_epoch,omitempty"`
	FencedReason string `json:"fenced_reason,omitempty"`
	UpdatedAt    string `json:"updated_at,omitempty"`

	// Unrecorded is a promotion that is not in the audit log yet: the store
	// was sealed.
	Unrecorded *Promotion `json:"unrecorded_promotion,omitempty"`

	// Hold says why the unfinished operations of the store wait for a person:
	// "was restored from a backup". The controller clears it once they do.
	Hold string `json:"hold_operations,omitempty"`
}

// Writable reports whether this controller may change anything.
func (r Role) Writable() bool { return r.Role == RoleActive }

// LoadRole reads the role file. A state directory without one is an active
// controller of epoch 1 (every controller before the standby feature).
func LoadRole(dir string) (Role, error) {
	b, err := os.ReadFile(filepath.Join(dir, RoleFile))
	if errors.Is(err, os.ErrNotExist) {
		return Role{Role: RoleActive, Epoch: 1}, nil
	}
	if err != nil {
		return Role{}, err
	}
	var r Role
	if err := json.Unmarshal(b, &r); err != nil {
		return Role{}, fmt.Errorf("ctlha: %s: %w", RoleFile, err)
	}
	switch r.Role {
	case RoleActive, RoleStandby, RoleFenced:
	default:
		return Role{}, fmt.Errorf("ctlha: %s: unknown role %q", RoleFile, r.Role)
	}
	if r.Epoch < 1 {
		r.Epoch = 1
	}
	return r, nil
}

// SaveRole writes the role file atomically.
func SaveRole(dir string, r Role) error {
	r.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return writeAtomic(filepath.Join(dir, RoleFile), append(b, '\n'), 0o600)
}

// Fence marks a controller as demoted: it serves reads but refuses every
// change, and its background jobs stop. Fencing an already fenced
// controller keeps the higher epoch.
func Fence(dir string, byEpoch int64, reason string) (Role, error) {
	r, err := LoadRole(dir)
	if err != nil {
		return r, err
	}
	if r.Role == RoleStandby {
		return r, errors.New("ctlha: a standby controller cannot be fenced; it never writes")
	}
	if byEpoch <= r.Epoch && r.Role == RoleActive {
		return r, fmt.Errorf("ctlha: epoch %d does not supersede this controller's epoch %d", byEpoch, r.Epoch)
	}
	if r.Role == RoleFenced && byEpoch <= r.FencedBy {
		return r, nil
	}
	r.Role = RoleFenced
	r.FencedBy = byEpoch
	r.FencedAt = time.Now().UTC().Format(time.RFC3339)
	r.FencedReason = reason
	return r, SaveRole(dir, r)
}

// RaiseEpoch makes the agents follow a restored controller: should the old one
// come back, they refuse it and it turns read-only.
func RaiseEpoch(dir string) (Role, error) {
	r, err := LoadRole(dir)
	if err != nil || r.Role != RoleActive {
		return r, err
	}
	r.Epoch++
	r.Hold = "was restored from a backup"
	return r, SaveRole(dir, r)
}

// Held clears Hold.
func Held(dir string) error {
	r, err := LoadRole(dir)
	if err != nil || r.Hold == "" {
		return err
	}
	r.Hold = ""
	return SaveRole(dir, r)
}

// Activate makes a fenced controller the active one again. The agents follow
// it from its first call, and refuse the one that superseded it.
func Activate(dir, actor, reason string) (Role, error) {
	r, err := LoadRole(dir)
	if err != nil {
		return r, err
	}
	switch r.Role {
	case RoleActive:
		return r, errors.New("this controller is active already")
	case RoleStandby:
		return r, errors.New("this is a standby controller; use promote")
	}
	r.Unrecorded = &Promotion{Actor: actor, Detail: fmt.Sprintf("epoch %d, active again after it was fenced by epoch %d at %s (%s): %s",
		max(r.Epoch, r.FencedBy)+1, r.FencedBy, r.FencedAt, r.FencedReason, reason)}
	r.Role, r.Epoch = RoleActive, max(r.Epoch, r.FencedBy)+1
	r.FencedBy, r.FencedAt, r.FencedReason = 0, "", ""
	r.Hold = "is active again after it was fenced"
	return r, SaveRole(dir, r)
}

func writeAtomic(p string, b []byte, mode os.FileMode) error {
	tmp := p + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmp, mode); err != nil {
		return err
	}
	return os.Rename(tmp, p)
}

// lock takes an exclusive lock on the state directory for a sync or a
// promotion (the standby loop and the promote command are separate processes).
func lock(dir string) (func(), error) {
	f, err := os.OpenFile(filepath.Join(dir, lockFile), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		f.Close()
		return nil, err
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		f.Close()
	}, nil
}
