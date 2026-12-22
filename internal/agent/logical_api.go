package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"time"
)

// LogicalTestRequest repeats the restore test of a stored backup.
type LogicalTestRequest struct {
	Conn        LogicalConn `json:"conn"`
	TestLimitGB int         `json:"test_limit_gb,omitempty"`
	Workers     int         `json:"workers,omitempty"`
}

// logicalRoutes registers the table and database backup endpoints.
func (s *Server) logicalRoutes(mux *http.ServeMux) {
	if s.Logical == nil {
		s.Logical = &Logical{B: s.Backup}
	}
	l := s.Logical
	answer := func(w http.ResponseWriter, r *http.Request, msg string, v any, err error) {
		switch {
		case errors.Is(err, ErrLogicalBusy):
			writeErr(w, http.StatusConflict, err)
		case errors.Is(err, ErrNoLogicalBackup):
			writeErr(w, http.StatusNotFound, err)
		default:
			s.reply(w, r, msg, v, err)
		}
	}
	mux.HandleFunc("GET /v1/logical", func(w http.ResponseWriter, r *http.Request) {
		out, err := l.List()
		answer(w, r, "", out, err)
	})
	mux.HandleFunc("GET /v1/logical/catalog", func(w http.ResponseWriter, r *http.Request) {
		out, err := l.Catalog(r.Context(), r.URL.Query().Get("database"))
		answer(w, r, "", out, err)
	})
	mux.HandleFunc("GET /v1/logical/status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, l.Status(time.Now()))
	})
	mux.HandleFunc("POST /v1/logical", func(w http.ResponseWriter, r *http.Request) {
		var req LogicalBackupRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		run, err := l.StartBackup(req, "controller")
		answer(w, r, req.Level+" backup of "+req.Database+" started", run, err)
	})
	mux.HandleFunc("POST /v1/logical/{id}/test", func(w http.ResponseWriter, r *http.Request) {
		var req LogicalTestRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		run, err := l.StartTest(r.PathValue("id"), req.Conn, req.TestLimitGB, req.Workers)
		answer(w, r, "restore test of "+r.PathValue("id")+" started", run, err)
	})
	mux.HandleFunc("POST /v1/logical/{id}/restore", func(w http.ResponseWriter, r *http.Request) {
		var req LogicalRestoreRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		req.ID = r.PathValue("id")
		run, err := l.StartRestore(req)
		answer(w, r, "restore of "+req.ID+" started ("+req.Mode+")", run, err)
	})
	mux.HandleFunc("DELETE /v1/logical/{id}", func(w http.ResponseWriter, r *http.Request) {
		answer(w, r, "backup "+r.PathValue("id")+" deleted", map[string]bool{"deleted": true}, l.Delete(r.PathValue("id")))
	})
	mux.HandleFunc("POST /v1/logical/cancel", func(w http.ResponseWriter, r *http.Request) {
		answer(w, r, "table/database operation cancelled", map[string]bool{"cancelled": true}, l.Cancel())
	})
}

// WriteMetrics writes the outcome of every schedule.
func (l *Logical) WriteMetrics(w io.Writer, now time.Time) {
	st := l.Status(now)
	names := make([]string, 0, len(st.Next))
	for n := range st.Next { // schedules that were removed are not reported
		names = append(names, n)
	}
	sort.Strings(names)
	if len(names) == 0 {
		return
	}
	fmt.Fprint(w, "# HELP pgforge_logical_backup_last_run_ok 1 if the last table or database backup of a schedule succeeded and passed its restore test.\n# TYPE pgforge_logical_backup_last_run_ok gauge\n")
	for _, n := range names {
		if s := st.Schedules[n]; s != nil {
			ok := 0
			if s.OK {
				ok = 1
			}
			fmt.Fprintf(w, "pgforge_logical_backup_last_run_ok{schedule=%q} %d\n", n, ok)
		}
	}
	fmt.Fprint(w, "# HELP pgforge_logical_backup_last_success_timestamp_seconds End of the last successful table or database backup of a schedule.\n# TYPE pgforge_logical_backup_last_success_timestamp_seconds gauge\n")
	for _, n := range names {
		if s := st.Schedules[n]; s != nil && s.LastSuccess != nil {
			fmt.Fprintf(w, "pgforge_logical_backup_last_success_timestamp_seconds{schedule=%q} %d\n", n, s.LastSuccess.Unix())
		}
	}
}

// ---- client ------------------------------------------------------------------

// LogicalList returns the table and database backups on the node.
func (c *Client) LogicalList(ctx context.Context) ([]LogicalBackupInfo, error) {
	var out []LogicalBackupInfo
	return out, c.do(ctx, http.MethodGet, "/v1/logical", nil, &out)
}

// LogicalCatalog lists the databases of the node and the tables of one.
func (c *Client) LogicalCatalog(ctx context.Context, db string) (*LogicalCatalog, error) {
	var out LogicalCatalog
	return &out, c.do(ctx, http.MethodGet, "/v1/logical/catalog?database="+url.QueryEscape(db), nil, &out)
}

// LogicalStatus reports the running or last operation on the node.
func (c *Client) LogicalStatus(ctx context.Context) (*LogicalStatus, error) {
	var out LogicalStatus
	return &out, c.do(ctx, http.MethodGet, "/v1/logical/status", nil, &out)
}

// LogicalBackup starts a table or database backup on the node.
func (c *Client) LogicalBackup(ctx context.Context, req LogicalBackupRequest) (*LogicalRun, error) {
	var out LogicalRun
	return &out, c.do(ctx, http.MethodPost, "/v1/logical", req, &out)
}

// LogicalTest starts the restore test of a stored backup.
func (c *Client) LogicalTest(ctx context.Context, id string, req LogicalTestRequest) (*LogicalRun, error) {
	var out LogicalRun
	return &out, c.do(ctx, http.MethodPost, "/v1/logical/"+id+"/test", req, &out)
}

// LogicalRestore starts a restore into the cluster.
func (c *Client) LogicalRestore(ctx context.Context, req LogicalRestoreRequest) (*LogicalRun, error) {
	var out LogicalRun
	return &out, c.do(ctx, http.MethodPost, "/v1/logical/"+req.ID+"/restore", req, &out)
}

// LogicalDelete removes a stored backup.
func (c *Client) LogicalDelete(ctx context.Context, id string) error {
	var out map[string]bool
	return c.do(ctx, http.MethodDelete, "/v1/logical/"+id, nil, &out)
}

// LogicalCancel stops the running operation.
func (c *Client) LogicalCancel(ctx context.Context) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/logical/cancel", struct{}{}, &out)
}
