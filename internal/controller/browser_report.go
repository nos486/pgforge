package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/nos486/pgforge/internal/agent"
)

// accessNode is the part of the agent API that sets rights.
type accessNode interface {
	StartSchemaAccess(ctx context.Context, a agent.SchemaAccess) (*agent.TableOpRun, error)
}

func (s *Server) browseSetAccess(w http.ResponseWriter, r *http.Request) {
	reason, ok := browserReason(w, r)
	var a agent.SchemaAccess
	if !ok || !browserBody(w, r, &a) {
		return
	}
	if _, err := agent.SchemaAccessSQL(a); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	t, err := s.browserTarget(r.Context(), r.PathValue("name"), "")
	if err != nil {
		writeBrowserErr(w, err)
		return
	}
	n, err := t.agent(t.primary)
	an, ok := n.(accessNode)
	if err == nil && !ok {
		err = errors.New("the agent of the primary cannot set permissions; update it")
	}
	if err != nil {
		writeErr(w, http.StatusNotImplemented, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
	defer cancel()
	_, err = t.wait(ctx, n, func() (*agent.TableOpRun, error) { return an.StartSchemaAccess(ctx, a) })
	s.browserAudit(r, t, "database.access", fmt.Sprintf("%s in schema %s of %s: %s, %s reason=%s", a.Role, a.Schema, a.Database, a.Level, outcome(err), reason))
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "primary": t.primary})
}

// BrowserReport is the state of every database of a cluster.
type BrowserReport struct {
	Node      string                  `json:"node"`
	Primary   string                  `json:"primary"`
	Databases []BrowserReportDatabase `json:"databases"`
	Roles     json.RawMessage         `json:"roles"`
}

// BrowserReportDatabase is one database of the report.
type BrowserReportDatabase struct {
	Name        string          `json:"name"`
	Owner       string          `json:"owner"`
	SizeBytes   int64           `json:"size_bytes"`
	Connections int             `json:"connections"`
	Largest     json.RawMessage `json:"largest,omitempty"`
	Tables      int             `json:"tables"`
	Report      json.RawMessage `json:"report,omitempty"`
	Error       string          `json:"error,omitempty"`
}

type reportRelation struct {
	Schema     string `json:"schema"`
	Name       string `json:"name"`
	Kind       string `json:"kind"`
	Hypertable bool   `json:"hypertable"`
	Rows       *int64 `json:"rows"`
	SizeBytes  int64  `json:"size_bytes"`
}

// largestTables keeps the n largest tables of a tree and counts them all.
func largestTables(tree json.RawMessage, n int) (json.RawMessage, int, error) {
	var t struct {
		Relations []reportRelation `json:"relations"`
	}
	if err := json.Unmarshal(tree, &t); err != nil {
		return nil, 0, err
	}
	tables := slices.DeleteFunc(t.Relations, func(r reportRelation) bool { return r.Kind == "v" || r.Kind == "f" })
	slices.SortStableFunc(tables, func(a, b reportRelation) int { return cmp.Compare(b.SizeBytes, a.SizeBytes) })
	out, err := json.Marshal(tables[:min(n, len(tables))])
	return out, len(tables), err
}

func (s *Server) browseReport(w http.ResponseWriter, r *http.Request) {
	t, err := s.browserTarget(r.Context(), r.PathValue("name"), r.URL.Query().Get("node"))
	if err != nil {
		writeBrowserErr(w, err)
		return
	}
	read := func(db, what string) (out json.RawMessage, err error) {
		err = t.with(r.Context(), db, false, func(n browserNode, l agent.BrowseLogin) (err error) {
			out, err = n.Browse(r.Context(), agent.BrowseRead{Login: l, What: what})
			return err
		})
		return out, err
	}
	rep := BrowserReport{Node: t.node, Primary: t.primary}
	raw, err := read("postgres", "databases")
	if err == nil {
		err = json.Unmarshal(raw, &rep.Databases)
	}
	if err != nil {
		writeBrowserErr(w, err)
		return
	}
	var access struct {
		Roles json.RawMessage `json:"roles"`
	}
	if raw, err = read("postgres", "access"); err == nil && json.Unmarshal(raw, &access) == nil {
		rep.Roles = access.Roles
	}
	for i := range rep.Databases {
		d := &rep.Databases[i]
		if d.Name == "postgres" {
			continue
		}
		// One database that cannot be read does not hide the others.
		tree, err := read(d.Name, "tree")
		if err == nil {
			d.Largest, d.Tables, err = largestTables(tree, 10)
		}
		if err == nil {
			d.Report, err = read(d.Name, "report")
		}
		if err != nil {
			d.Error = err.Error()
		}
	}
	writeJSON(w, http.StatusOK, rep)
}
