package agent

import (
	"context"
	"errors"
	"net/http"

	"github.com/nos486/pgforge/internal/correlate"
)

// metricsRoutes serves the controller's metric queries (plan §8b.6). Only
// the agent on the controller host has a VictoriaMetrics; the request names
// a fixed catalog series, never a raw query.
func (s *Server) metricsRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/monitoring/series", func(w http.ResponseWriter, r *http.Request) {
		var req correlate.Request
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if err := req.Check(); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if s.Metrics == nil || s.Metrics.URL == "" {
			writeErr(w, http.StatusNotFound, errors.New("no VictoriaMetrics on this node"))
			return
		}
		out, err := s.Metrics.Fetch(r.Context(), req)
		s.reply(w, r, "", out, err)
	})
}

// Series runs a catalog series on the controller host's VictoriaMetrics.
func (c *Client) Series(ctx context.Context, req correlate.Request) (*correlate.Result, error) {
	var out correlate.Result
	if err := c.do(ctx, http.MethodPost, "/v1/monitoring/series", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}
