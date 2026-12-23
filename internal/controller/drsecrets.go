package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/scram"
	"github.com/nos486/pgforge/internal/spec"
)

// The roles of a DR site are the primary site's, passwords included. After a
// rotation there the DR site's files still have the old ones: its replication
// fails at the next reconnect. LateLoop brings them up to date.

// fromPrimary is the primary site's value of a password that a DR site shares
// with it. replicated: the role on the DR site gets it through replication.
func (s *Server) fromPrimary(ctx context.Context, c *spec.Cluster, m orchestrator.ManagedSecret) (value string, replicated bool, err error) {
	if !c.IsStandbyCluster() || !slices.Contains(spec.DRSharedSecrets, m.Name) {
		return "", false, nil
	}
	ps, err := s.Store.Secrets(ctx, c.DR.StandbyOf.Cluster)
	return ps[m.Name], true, err
}

// behindPrimary lists the passwords that changed on the primary site of a DR
// site and not on the DR site yet.
func (s *Server) behindPrimary(ctx context.Context, name string) (primary string, out []orchestrator.ManagedSecret, err error) {
	c, _, err := s.loadDRSpec(ctx, name)
	if err != nil || !c.IsStandbyCluster() {
		return "", nil, err
	}
	primary = c.DR.StandbyOf.Cluster
	ps, err := s.Store.Secrets(ctx, primary)
	if err != nil {
		return "", nil, err
	}
	ds, err := s.Store.Secrets(ctx, name)
	if err != nil {
		return "", nil, err
	}
	for _, m := range orchestrator.ManagedSecrets {
		if slices.Contains(spec.DRSharedSecrets, m.Name) && ps[m.Name] != "" && ds[m.Name] != "" && ps[m.Name] != ds[m.Name] {
			out = append(out, m)
		}
	}
	// The passwords of application users are in no file.
	for n, v := range ps {
		if ds[n] != v && slices.ContainsFunc(spec.DRSharedSecretPrefixes, func(p string) bool { return strings.HasPrefix(n, p) }) {
			if err := s.Store.PutSecret(ctx, name, n, v); err != nil {
				return "", nil, err
			}
		}
	}
	return primary, out, nil
}

// stillBehind tells whether one of the passwords is not taken over yet.
func (s *Server) stillBehind(ctx context.Context, name string, list []orchestrator.ManagedSecret) (bool, error) {
	_, l, err := s.behindPrimary(ctx, name)
	return slices.ContainsFunc(l, func(m orchestrator.ManagedSecret) bool { return slices.Contains(list, m) }), err
}

// ownPasswords gives the service roles of a promoted site the passwords that
// its files have. The primary site may have been lost in the middle of a
// rotation, or after one that did not get here.
func (s *Server) ownPasswords(ctx context.Context, sc *siteCtx, leader string, ev func(string, string, orchestrator.Status, string, ...any)) {
	n := sc.conn.Nodes[leader]
	if _, ok := n.(orchestrator.RotateNode); !ok {
		ev("passwords", leader, orchestrator.Skipped, "the agent cannot set service passwords (upgrade it)")
		return
	}
	if err := s.setServicePasswords(ctx, sc.c.Name, n, sc.secrets, "ended by the promotion"); err != nil {
		ev("passwords", leader, orchestrator.Failed, "%v (rotate it on %s)", err, sc.c.Name)
		return
	}
	ev("passwords", leader, orchestrator.OK, "the service roles have this site's passwords")
}

// setServicePasswords gives the service roles on the primary the passwords
// that the files have, and ends rotations that did not finish.
func (s *Server) setServicePasswords(ctx context.Context, cluster string, primary orchestrator.Node, secrets map[string]string, why string) error {
	n, ok := primary.(orchestrator.RotateNode)
	if !ok {
		return errors.New("the agent cannot set service passwords (upgrade it)")
	}
	for _, m := range orchestrator.ManagedSecrets {
		pw := secrets[m.Name]
		if m.Role == "" || pw == "" || !slices.Contains(spec.DRSharedSecrets, m.Name) {
			continue
		}
		v, err := scram.Verifier(pw)
		if err == nil {
			err = n.SetServicePassword(ctx, m.Role, v)
		}
		if err == nil {
			err = s.Store.AbortRotation(ctx, cluster, m.Name, why)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", m.Name, err)
		}
	}
	return nil
}
