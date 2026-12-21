package controller

import (
	"net/http"
	"strings"

	"github.com/nos486/pgforge/docs/runbooks"
)

// runbooks serves the alert runbooks of docs/runbooks without a token, so the
// runbook_url of every vmalert rule opens straight from an alert e-mail or
// webhook. The pages hold no cluster data.
//
//	GET /runbooks/index.json   every alert with its summary and severity
//	GET /runbooks/<Alert>.md   the Markdown source
//	GET /runbooks/[<Alert>]    the viewer page, which renders the Markdown
func (s *Server) runbooks(w http.ResponseWriter, r *http.Request) {
	page := strings.TrimPrefix(r.URL.Path, "/runbooks/")
	switch {
	case page == "index.json":
		writeJSON(w, http.StatusOK, runbooks.List())
	case strings.HasSuffix(page, ".md"):
		b, ok := runbooks.Get(strings.TrimSuffix(page, ".md"))
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
		_, _ = w.Write(b)
	case page == "" || page == runbooks.Index || runbooks.Has(page):
		b, err := uiFS.ReadFile("ui/runbook.html")
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(b)
	default:
		http.NotFound(w, r)
	}
}
