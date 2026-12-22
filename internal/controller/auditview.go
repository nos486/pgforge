package controller

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/siem"
	"github.com/nos486/pgforge/internal/store"
)

// Audit viewer (plan §14): the hash-chained audit log filtered by actor,
// action, target, detail text and time, the result of verifying the whole
// chain, and the state of the SIEM export.
//
//	GET /api/v1/audit?actor=&action=&target=&q=&since=&until=&before=&limit=
//	GET /api/v1/audit?...&format=jsonl   the same entries as a JSON-lines download
//	GET /api/v1/audit/export             SIEM sinks: cursor, lag, last error
//
// actor and action match exactly, or as a prefix when they end in "*"; target
// and q match a substring. since/until take RFC 3339 or YYYY-MM-DD (UTC).
// Entries come newest first; pass next_before as before for the next page.

func parseAuditTime(v string) (time.Time, error) {
	if v == "" {
		return time.Time{}, nil
	}
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05", "2006-01-02T15:04", "2006-01-02"} {
		if t, err := time.Parse(layout, v); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("bad time %q: use RFC 3339 or YYYY-MM-DD", v)
}

func auditFilter(r *http.Request) (store.AuditFilter, error) {
	q := r.URL.Query()
	f := store.AuditFilter{
		Actor:  strings.TrimSpace(q.Get("actor")),
		Action: strings.TrimSpace(q.Get("action")),
		Target: strings.TrimSpace(q.Get("target")),
		Text:   strings.TrimSpace(q.Get("q")),
	}
	var err error
	if f.Since, err = parseAuditTime(q.Get("since")); err != nil {
		return f, err
	}
	if f.Until, err = parseAuditTime(q.Get("until")); err != nil {
		return f, err
	}
	if v := q.Get("before"); v != "" {
		if f.Before, err = strconv.ParseInt(v, 10, 64); err != nil || f.Before < 0 {
			return f, errors.New("before must be an entry id")
		}
	}
	f.Limit = 200
	if v := q.Get("limit"); v != "" {
		if f.Limit, err = strconv.Atoi(v); err != nil || f.Limit < 1 || f.Limit > 5000 {
			return f, errors.New("limit must be 1..5000")
		}
	}
	return f, nil
}

func (s *Server) audit(w http.ResponseWriter, r *http.Request) {
	f, err := auditFilter(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	f.Clusters = principalOf(r).clustersWith(PermAudit)
	entries, err := s.Store.SearchAudit(r.Context(), f)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if entries == nil {
		entries = []store.AuditEntry{}
	}
	if r.URL.Query().Get("format") == "jsonl" {
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.Header().Set("Content-Disposition", `attachment; filename="pgforge-audit.jsonl"`)
		enc := json.NewEncoder(w)
		enc.SetEscapeHTML(false)
		for _, e := range entries {
			_ = enc.Encode(e)
		}
		return
	}
	ver, err := s.Store.VerifyAuditChain(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	actors, actions, err := s.Store.AuditFacets(r.Context(), f.Clusters)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	out := map[string]any{
		"entries":      entries,
		"chain_ok":     ver.OK, // kept for older clients
		"verification": ver,
		"actors":       nonNil(actors),
		"actions":      nonNil(actions),
	}
	if f.Clusters == nil {
		out["export"] = s.auditExportStatus(r)
	} else { // where the log is shipped to is not a cluster's business
		out["export"] = auditExport{Sinks: []siem.SinkStatus{}}
	}
	if len(entries) == f.Limit {
		out["next_before"] = entries[len(entries)-1].ID
	}
	writeJSON(w, http.StatusOK, out)
}

func nonNil(l []string) []string {
	if l == nil {
		return []string{}
	}
	return l
}

type auditExport struct {
	Enabled bool              `json:"enabled"`
	Sinks   []siem.SinkStatus `json:"sinks"`
}

func (s *Server) auditExportStatus(r *http.Request) auditExport {
	out := auditExport{Enabled: s.AuditExport.Enabled(), Sinks: s.AuditExport.Status(r.Context())}
	if out.Sinks == nil {
		out.Sinks = []siem.SinkStatus{}
	}
	return out
}

func (s *Server) getAuditExport(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.auditExportStatus(r))
}

// auditExportMetrics adds the SIEM export state to /metrics.
func (s *Server) auditExportMetrics(w http.ResponseWriter, r *http.Request) {
	sts := s.AuditExport.Status(r.Context())
	if len(sts) == 0 {
		return
	}
	fmt.Fprint(w, "# HELP pgforge_audit_export_lag_entries Audit entries not shipped to the sink yet.\n# TYPE pgforge_audit_export_lag_entries gauge\n")
	for _, st := range sts {
		fmt.Fprintf(w, "pgforge_audit_export_lag_entries{sink=%q,target=%q} %d\n", st.Name, st.Target, st.Lag)
	}
	fmt.Fprint(w, "# HELP pgforge_audit_export_failures Consecutive failed export attempts.\n# TYPE pgforge_audit_export_failures gauge\n")
	for _, st := range sts {
		fmt.Fprintf(w, "pgforge_audit_export_failures{sink=%q,target=%q} %d\n", st.Name, st.Target, st.Failures)
	}
	fmt.Fprint(w, "# HELP pgforge_audit_export_last_shipped_timestamp_seconds Time of the last successful export (0 before the first).\n# TYPE pgforge_audit_export_last_shipped_timestamp_seconds gauge\n")
	for _, st := range sts {
		var ts int64
		if !st.LastShippedAt.IsZero() {
			ts = st.LastShippedAt.Unix()
		}
		fmt.Fprintf(w, "pgforge_audit_export_last_shipped_timestamp_seconds{sink=%q,target=%q} %d\n", st.Name, st.Target, ts)
	}
	fmt.Fprint(w, "# HELP pgforge_audit_export_chain_broken_entry First entry shipped with chain=broken (0 when none).\n# TYPE pgforge_audit_export_chain_broken_entry gauge\n")
	for _, st := range sts {
		fmt.Fprintf(w, "pgforge_audit_export_chain_broken_entry{sink=%q,target=%q} %d\n", st.Name, st.Target, st.ChainBrokenAt)
	}
}
