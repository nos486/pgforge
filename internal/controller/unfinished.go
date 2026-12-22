package controller

import (
	"context"
	"encoding/json"

	"github.com/nos486/pgforge/internal/orchestrator"
)

func unfinishedKey(cluster string) string { return "unfinished_apply/" + cluster }

// rememberUnfinished makes the next apply of the cluster load the files that
// a failed or interrupted one wrote but no service loaded.
func (s *Server) rememberUnfinished(ctx context.Context, ro *orchestrator.Rollout) error {
	key := unfinishedKey(ro.Cluster.Name)
	old, err := s.Store.Setting(ctx, key)
	if err != nil {
		return err
	}
	if old != "" {
		if err := json.Unmarshal([]byte(old), &ro.Unfinished); err != nil {
			return err
		}
	}
	ro.KeepUnfinished = func(files map[string][]string) {
		v := ""
		if len(files) > 0 {
			b, err := json.Marshal(files)
			if err != nil {
				s.Log.Warn("remember unfinished files", "err", err)
				return
			}
			v = string(b)
		}
		if v == old {
			return
		}
		old = v
		// The apply may end because its context did, and this must stay.
		if err := s.Store.SetState(context.WithoutCancel(ctx), key, v); err != nil {
			s.Log.Warn("remember unfinished files", "cluster", ro.Cluster.Name, "err", err)
		}
	}
	return nil
}
