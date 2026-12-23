package agent

import (
	"context"
	"errors"
	"net/http"
	"time"
)

// pitrRoutes registers the point-in-time restore endpoints.
func (s *Server) pitrRoutes(mux *http.ServeMux) {
	if s.PITR == nil {
		s.PITR = &PITR{B: s.Backup}
	}
	p := s.PITR
	if p.B != nil {
		p.Resume()
	}
	busy := func(w http.ResponseWriter, r *http.Request, msg string, v any, err error) {
		if errors.Is(err, ErrPITRBusy) {
			writeErr(w, http.StatusConflict, err)
			return
		}
		s.reply(w, r, msg, v, err)
	}
	mux.HandleFunc("POST /v1/pitr/check", func(w http.ResponseWriter, r *http.Request) {
		var t PITRTarget
		if err := decode(r, &t); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		out, err := p.Check(r.Context(), t, time.Now())
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("POST /v1/pitr/side", func(w http.ResponseWriter, r *http.Request) {
		var req PITRSideRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		run, err := p.StartSide(req)
		busy(w, r, "side restore started: "+req.Target.String(), run, err)
	})
	mux.HandleFunc("GET /v1/pitr/side", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, p.SideStatus())
	})
	mux.HandleFunc("DELETE /v1/pitr/side", func(w http.ResponseWriter, r *http.Request) {
		busy(w, r, "side instance dropped", map[string]bool{"dropped": true}, p.DropSide(r.Context()))
	})
	mux.HandleFunc("GET /v1/pitr/ready", func(w http.ResponseWriter, r *http.Request) {
		s.reply(w, r, "", map[string]bool{"ready": true}, p.Ready(r.Context()))
	})
	mux.HandleFunc("POST /v1/pitr/postgres/stop", func(w http.ResponseWriter, r *http.Request) {
		s.reply(w, r, "postgres stopped for a restore", map[string]bool{"stopped": true}, p.StopPostgres(r.Context()))
	})
	mux.HandleFunc("POST /v1/pitr/restore", func(w http.ResponseWriter, r *http.Request) {
		var req PITRRestoreRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		run, err := p.StartRestore(r.Context(), req)
		busy(w, r, "in-place restore started: "+req.Target.String(), run, err)
	})
	mux.HandleFunc("POST /v1/pg/wal/move", func(w http.ResponseWriter, r *http.Request) {
		var req WALMoveRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		run, err := p.StartWALMove(r.Context(), req)
		busy(w, r, "moving pg_wal to the WAL disk", run, err)
	})
	mux.HandleFunc("GET /v1/pitr/restore", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, p.RestoreStatus())
	})
	mux.HandleFunc("POST /v1/pg/restore-point", func(w http.ResponseWriter, r *http.Request) {
		var req RestorePointRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		lsn, err := s.Ops.RestorePoint(r.Context(), req.Name)
		s.reply(w, r, "restore point created: "+req.Name, map[string]string{"name": req.Name, "lsn": lsn}, err)
	})
}

// RestorePointRequest names a restore point.
type RestorePointRequest struct {
	Name string `json:"name"`
}

// PITRCheck runs the pre-checks on the repository host.
func (c *Client) PITRCheck(ctx context.Context, t PITRTarget) (*PITRCheck, error) {
	var out PITRCheck
	return &out, c.do(ctx, http.MethodPost, "/v1/pitr/check", t, &out)
}

// PITRReady fails when something else than PostgreSQL works on the data directory.
func (c *Client) PITRReady(ctx context.Context) error {
	return c.do(ctx, http.MethodGet, "/v1/pitr/ready", nil, nil)
}

// PITRSideStart starts a side restore on the repository host.
func (c *Client) PITRSideStart(ctx context.Context, req PITRSideRequest) (*PITRRun, error) {
	var out PITRRun
	return &out, c.do(ctx, http.MethodPost, "/v1/pitr/side", req, &out)
}

// PITRSideStatus reports the side instance (nil when none ever ran).
func (c *Client) PITRSideStatus(ctx context.Context) (*PITRRun, error) {
	var out *PITRRun
	return out, c.do(ctx, http.MethodGet, "/v1/pitr/side", nil, &out)
}

// PITRSideDrop removes the side instance.
func (c *Client) PITRSideDrop(ctx context.Context) error {
	var out map[string]bool
	return c.do(ctx, http.MethodDelete, "/v1/pitr/side", nil, &out)
}

// PITRStopPostgres stops Patroni and PostgreSQL on a database node.
func (c *Client) PITRStopPostgres(ctx context.Context) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/pitr/postgres/stop", struct{}{}, &out)
}

// PITRRestoreStart starts an in-place restore on a database node.
func (c *Client) PITRRestoreStart(ctx context.Context, req PITRRestoreRequest) (*PITRRun, error) {
	var out PITRRun
	return &out, c.do(ctx, http.MethodPost, "/v1/pitr/restore", req, &out)
}

// WALMove starts to move pg_wal of a stopped node to the WAL disk;
// PITRRestoreStatus follows it.
func (c *Client) WALMove(ctx context.Context, req WALMoveRequest) (*PITRRun, error) {
	var out PITRRun
	return &out, c.do(ctx, http.MethodPost, "/v1/pg/wal/move", req, &out)
}

// PITRRestoreStatus reports the node's last in-place restore.
func (c *Client) PITRRestoreStatus(ctx context.Context) (*PITRRun, error) {
	var out *PITRRun
	return out, c.do(ctx, http.MethodGet, "/v1/pitr/restore", nil, &out)
}

// RestorePoint creates a named restore point on the node (the primary).
func (c *Client) RestorePoint(ctx context.Context, name string) (string, error) {
	var out map[string]string
	err := c.do(ctx, http.MethodPost, "/v1/pg/restore-point", RestorePointRequest{Name: name}, &out)
	return out["lsn"], err
}
