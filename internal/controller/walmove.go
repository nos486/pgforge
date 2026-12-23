package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/pgconfig"
)

// walMoveNode is what moving pg_wal needs from an agent.
type walMoveNode interface {
	WAL(ctx context.Context) (*agent.WALReport, error)
	PITRStopPostgres(ctx context.Context) error
	WALMove(ctx context.Context, req agent.WALMoveRequest) (*agent.PITRRun, error)
	PITRRestoreStatus(ctx context.Context) (*agent.PITRRun, error)
}

// moveMemberWAL moves a member's pg_wal from the data directory to the WAL
// disk. The server is down while its WAL is copied.
func (s *Server) moveMemberWAL(w http.ResponseWriter, r *http.Request) {
	m := r.PathValue("member")
	s.memberJob(w, r, "move-wal", func(ctx context.Context, ex *pgconfig.Executor) (string, error) {
		return "", s.moveWAL(ctx, ex, m)
	})
}

func (s *Server) moveWAL(ctx context.Context, ex *pgconfig.Executor, name string) error {
	if name == ex.Kept {
		return errKept(name, "its WAL cannot move now")
	}
	c := ex.Cluster
	n, ok := ex.Nodes[name].(walMoveNode)
	if !ok {
		return fmt.Errorf("the agent on %s cannot move pg_wal; upgrade it", name)
	}
	rep, err := n.WAL(ctx)
	if err != nil {
		return err
	}
	if rep.Location.Dir == "" {
		return fmt.Errorf("the agent on %s does not say where pg_wal is; upgrade it", name)
	}
	if !rep.Location.InData {
		return fmt.Errorf("pg_wal of %s is already on the WAL disk (%s)", name, rep.Location.Dir)
	}
	cl, err := ex.State(ctx)
	if err != nil {
		return err
	}
	leader, ok := cl.Leader()
	switch {
	case !ok:
		return errors.New("the cluster has no primary; fix that first")
	case leader.Name == name && len(cl.Members) > 1:
		return fmt.Errorf("%s is the primary: switch over first, then move its WAL", name)
	}
	poll := s.pitrPoll()
	ex.Emit("stop", name, orchestrator.Started, "Patroni and PostgreSQL")
	err = n.PITRStopPostgres(ctx)
	if err != nil {
		ex.Emit("stop", name, orchestrator.Failed, err.Error())
	} else {
		ex.Emit("stop", name, orchestrator.OK, "stopped cleanly")
		ex.Emit("move", name, orchestrator.Started, "copy pg_wal to the WAL disk")
		var run *agent.PITRRun
		if run, err = n.WALMove(ctx, agent.WALMoveRequest{Image: c.Images.Registry + "/" + c.Images.Postgres, PGMajor: c.PGMajor}); err == nil {
			run, err = waitPITR(ctx, poll, run.Started, n.PITRRestoreStatus)
		}
		if err != nil {
			ex.Emit("move", name, orchestrator.Failed, err.Error())
		} else {
			ex.Emit("move", name, orchestrator.OK, run.Log)
		}
	}
	// Whatever happened, pg_wal is complete in its old or its new place.
	ex.Emit("start", name, orchestrator.Started, "Patroni and PostgreSQL")
	serr := ex.Nodes[name].ComposeUp(ctx, "postgres", false)
	if serr == nil {
		serr = waitState(ctx, ex, poll, pitrStartTimeout, func(cl *patroni.Cluster) bool {
			m, ok := cl.Member(name)
			return ok && m.Healthy()
		}, name+" did not start")
	}
	if serr != nil {
		ex.Emit("start", name, orchestrator.Failed, serr.Error())
		return errors.Join(err, serr)
	}
	ex.Emit("start", name, orchestrator.OK, "running")
	return err
}
