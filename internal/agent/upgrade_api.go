package agent

import (
	"context"
	"errors"
	"net/http"
)

// upgradeRoutes registers the major-upgrade endpoints.
func (s *Server) upgradeRoutes(mux *http.ServeMux) {
	if s.Upgrade == nil {
		s.Upgrade = &Upgrade{B: s.Backup}
	}
	if s.PITR == nil {
		s.PITR = &PITR{B: s.Backup}
	}
	u, stopped := s.Upgrade, s.PITR.postgresStopped
	busy := func(w http.ResponseWriter, r *http.Request, msg string, v any, err error) {
		if errors.Is(err, ErrUpgradeBusy) {
			writeErr(w, http.StatusConflict, err)
			return
		}
		s.reply(w, r, msg, v, err)
	}
	mux.HandleFunc("GET /v1/upgrade", func(w http.ResponseWriter, r *http.Request) {
		s.reply(w, r, "", u.Status(), nil)
	})
	mux.HandleFunc("POST /v1/upgrade/rehearse", func(w http.ResponseWriter, r *http.Request) {
		var req UpgradeRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		run, err := u.StartRehearsal(req)
		busy(w, r, "major upgrade rehearsal started", run, err)
	})
	mux.HandleFunc("POST /v1/upgrade/data", func(w http.ResponseWriter, r *http.Request) {
		var req UpgradeRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		run, err := u.StartData(r.Context(), req, stopped)
		busy(w, r, "pg_upgrade started", run, err)
	})
	mux.HandleFunc("POST /v1/upgrade/revert", func(w http.ResponseWriter, r *http.Request) {
		msg, err := u.Revert(r.Context(), stopped)
		s.reply(w, r, "upgrade reverted", map[string]string{"result": msg}, err)
	})
	mux.HandleFunc("POST /v1/upgrade/commit", func(w http.ResponseWriter, r *http.Request) {
		u.Commit()
		s.reply(w, r, "upgrade committed", map[string]bool{"ok": true}, nil)
	})
	mux.HandleFunc("POST /v1/upgrade/set-aside", func(w http.ResponseWriter, r *http.Request) {
		var req UpgradeRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		msg, err := u.SetAside(r.Context(), req.OldMajor, stopped)
		s.reply(w, r, "old data set aside", map[string]string{"result": msg}, err)
	})
	mux.HandleFunc("POST /v1/upgrade/finalize", func(w http.ResponseWriter, r *http.Request) {
		var req UpgradeRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		msg, err := u.Finalize(r.Context(), req.OldMajor, req.NewMajor)
		s.reply(w, r, "upgrade finalized", map[string]string{"result": msg}, err)
	})
}

// UpgradeStatus is the node's last upgrade step (nil if none).
func (c *Client) UpgradeStatus(ctx context.Context) (*UpgradeRun, error) {
	var out *UpgradeRun
	return out, c.do(ctx, http.MethodGet, "/v1/upgrade", nil, &out)
}

// UpgradeRehearse starts a rehearsal on the repository host.
func (c *Client) UpgradeRehearse(ctx context.Context, req UpgradeRequest) (*UpgradeRun, error) {
	var out UpgradeRun
	return &out, c.do(ctx, http.MethodPost, "/v1/upgrade/rehearse", req, &out)
}

// UpgradeData starts pg_upgrade on a stopped database node.
func (c *Client) UpgradeData(ctx context.Context, req UpgradeRequest) (*UpgradeRun, error) {
	var out UpgradeRun
	return &out, c.do(ctx, http.MethodPost, "/v1/upgrade/data", req, &out)
}

func (c *Client) upgradeCall(ctx context.Context, path string, req any) (string, error) {
	var out map[string]string
	err := c.do(ctx, http.MethodPost, path, req, &out)
	return out["result"], err
}

// UpgradeRevert puts the old data directory back (before the new major started).
func (c *Client) UpgradeRevert(ctx context.Context) (string, error) {
	return c.upgradeCall(ctx, "/v1/upgrade/revert", struct{}{})
}

// UpgradeCommit records that the new major started.
func (c *Client) UpgradeCommit(ctx context.Context) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/upgrade/commit", struct{}{}, &out)
}

// UpgradeSetAside moves a stopped replica's old data out of the way.
func (c *Client) UpgradeSetAside(ctx context.Context, oldMajor int) (string, error) {
	return c.upgradeCall(ctx, "/v1/upgrade/set-aside", UpgradeRequest{OldMajor: oldMajor})
}

// UpgradeFinalize removes the old data and WAL.
func (c *Client) UpgradeFinalize(ctx context.Context, oldMajor, newMajor int) (string, error) {
	return c.upgradeCall(ctx, "/v1/upgrade/finalize", UpgradeRequest{OldMajor: oldMajor, NewMajor: newMajor})
}
