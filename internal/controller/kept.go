package controller

import (
	"context"
	"fmt"
	"slices"

	"github.com/nos486/pgforge/internal/orchestrator"
)

// The replica that a major upgrade keeps stopped on the old major is the way
// back until a person finalizes. Until then the cluster is used, so other
// jobs run, and they leave the PostgreSQL of that server alone
// (orchestrator/kept.go).

// keptServer is that replica, "" when there is none.
func (s *Server) keptServer(ctx context.Context, cluster string) (string, error) {
	st, err := s.upgradeState(ctx, cluster)
	if err != nil {
		return "", err
	}
	return st.kept(), nil
}

func (st *UpgradeState) kept() string {
	switch st.Phase {
	case upgradeDone:
		return st.KeptReplica
	case upgradeFinalizing: // it is, until its old data goes
		if !slices.Contains(st.Copying, st.KeptReplica) && !slices.Contains(st.Joined, st.KeptReplica) {
			return st.KeptReplica
		}
	}
	return ""
}

// refuseKept refuses a change of servers that takes the kept replica away.
func (s *Server) refuseKept(ctx context.Context, cluster string, x *serverChange) error {
	kept, err := s.keptServer(ctx, cluster)
	if err != nil || kept == "" || !slices.Contains(x.leaving(), kept) {
		return err
	}
	return errKept(kept, "it cannot be removed or replaced now")
}

func errKept(kept, so string) error {
	return fmt.Errorf("%s waits on the previous PostgreSQL major as the way back of the upgrade, so %s: finalize the upgrade, or roll it back, first (detailed view, Updates and upgrades, Major upgrade)", kept, so)
}

// withoutKept leaves the kept replica out of the servers to finish later:
// Finalize and the rollback write all its files.
func withoutKept(left map[string]orchestrator.Left, kept string) map[string]orchestrator.Left {
	if kept == "" || left[kept].Wait == orchestrator.WaitAgent { // it may lack files of other services
		return left
	}
	out := map[string]orchestrator.Left{}
	for n, l := range left {
		if n != kept {
			out[n] = l
		}
	}
	return out
}
