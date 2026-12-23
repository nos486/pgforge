package controller

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/scram"
	"github.com/nos486/pgforge/internal/spec"
)

// Database browser: a small pgAdmin inside the panel. Panel permissions map
// to two database roles (agent/browser.go): data.read signs in as a role that
// can only read, data.write as one that can also change data. Structured
// table operations need config.apply. Everything is audited.

const (
	browserPasswordAge = 12 * time.Hour   // then new passwords are made
	browserRefresh     = 10 * time.Minute // then rights on new databases are added
	browserAuditSQL    = 4000
)

type browserNode interface {
	BrowseRoles(ctx context.Context, q agent.BrowseRoles) error
	Browse(ctx context.Context, q agent.BrowseRead) (json.RawMessage, error)
	Query(ctx context.Context, q agent.BrowseQuery) (*agent.BrowseResult, error)
	Rows(ctx context.Context, q agent.BrowseRows) (*agent.BrowseResult, error)
	Edit(ctx context.Context, q agent.BrowseEdit) (int, error)
	StartTableOp(ctx context.Context, op agent.TableOp) (*agent.TableOpRun, error)
	TableOpRun(ctx context.Context, id string) (*agent.TableOpRun, error)
	DataSpace(ctx context.Context) (agent.FSUsage, error)
}

// browserLogin holds the passwords of a cluster's browser roles. They exist
// only here and are replaced when the controller starts and twice a day.
type browserLogin struct {
	mu              sync.Mutex
	read, write     string
	made, refreshed time.Time
}

type browserState struct {
	mu     sync.Mutex
	logins map[string]*browserLogin
	stop   map[string]bool // jobs asked to stop
}

func (b *browserState) login(cluster string) *browserLogin {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.logins == nil {
		b.logins = map[string]*browserLogin{}
	}
	if b.logins[cluster] == nil {
		b.logins[cluster] = &browserLogin{}
	}
	return b.logins[cluster]
}

func (b *browserState) stopped(job string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.stop[job]
}

// BrowserRowsRequest is one page of a table.
type BrowserRowsRequest struct {
	Database string               `json:"database"`
	Schema   string               `json:"schema"`
	Table    string               `json:"table"`
	Sort     string               `json:"sort,omitempty"`
	Desc     bool                 `json:"desc,omitempty"`
	Filters  []agent.BrowseFilter `json:"filters,omitempty"`
	Limit    int                  `json:"limit,omitempty"`
	Offset   int                  `json:"offset,omitempty"`
}

// BrowserQueryRequest is one statement.
type BrowserQueryRequest struct {
	Database   string `json:"database"`
	SQL        string `json:"sql"`
	MaxRows    int    `json:"max_rows,omitempty"`        // default 500, at most 5000
	TimeoutSec int    `json:"timeout_seconds,omitempty"` // default 30, at most 300
}

// BrowserEditRequest saves row changes.
type BrowserEditRequest struct {
	Database string               `json:"database"`
	Schema   string               `json:"schema"`
	Table    string               `json:"table"`
	Changes  []agent.BrowseChange `json:"changes"`
}

// BrowserCompressionRequest compresses or decompresses chunks. Without
// Chunks it takes every chunk older than OlderThanDays; the chunk that still
// receives new rows is never compressed.
type BrowserCompressionRequest struct {
	Database      string   `json:"database"`
	Schema        string   `json:"schema"`
	Table         string   `json:"table"`
	Action        string   `json:"action"` // compress | decompress
	Chunks        []string `json:"chunks,omitempty"`
	OlderThanDays int      `json:"older_than_days,omitempty"`
	SegmentBy     []string `json:"segment_by,omitempty"` // used when compression is not set up yet
	OrderBy       string   `json:"order_by,omitempty"`
	PolicyDays    int      `json:"policy_days,omitempty"`   // compress: keep compressing chunks older than this
	RemovePolicy  bool     `json:"remove_policy,omitempty"` // decompress: stop the automatic compression
	// SlowOK goes on where commits of applications would wait long for the
	// synchronous replica.
	SlowOK bool `json:"slow_ok,omitempty"`
}

func (s *Server) browserRoutes(api *http.ServeMux) {
	api.HandleFunc("GET /api/v1/clusters/{name}/browser/databases", s.browseCatalog("databases"))
	api.HandleFunc("GET /api/v1/clusters/{name}/browser/tree", s.browseCatalog("tree"))
	api.HandleFunc("GET /api/v1/clusters/{name}/browser/table", s.browseCatalog("table"))
	api.HandleFunc("GET /api/v1/clusters/{name}/browser/chunks", s.browseCatalog("chunks"))
	api.HandleFunc("GET /api/v1/clusters/{name}/browser/access", s.browseCatalog("access"))
	api.HandleFunc("PUT /api/v1/clusters/{name}/browser/access", s.browseSetAccess)
	api.HandleFunc("GET /api/v1/clusters/{name}/browser/report", s.browseReport)
	api.HandleFunc("POST /api/v1/clusters/{name}/browser/rows", s.browseRows)
	api.HandleFunc("POST /api/v1/clusters/{name}/browser/query", s.browseQuery)
	api.HandleFunc("POST /api/v1/clusters/{name}/browser/execute", s.browseExecute)
	api.HandleFunc("POST /api/v1/clusters/{name}/browser/edit", s.browseEdit)
	api.HandleFunc("POST /api/v1/clusters/{name}/browser/table", s.browseTableOp)
	api.HandleFunc("POST /api/v1/clusters/{name}/browser/compression", s.browseCompression)
	api.HandleFunc("POST /api/v1/clusters/{name}/browser/convert/plan", s.browseConvertPlan)
	api.HandleFunc("POST /api/v1/clusters/{name}/browser/convert", s.browseConvert)
	api.HandleFunc("POST /api/v1/clusters/{name}/browser/jobs/{job}/stop", s.browseStop)
}

// errBrowser is a problem with the request or the statement, not the server.
type errBrowser struct{ error }

// browserTarget is where a request runs.
type browserTarget struct {
	s       *Server
	c       *spec.Cluster
	version int
	primary string
	node    string
	conn    *orchestrator.Conn
}

func (s *Server) browserTarget(ctx context.Context, name, node string) (*browserTarget, error) {
	row, err := s.Store.GetCluster(ctx, name)
	if err != nil {
		return nil, err
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		return nil, err
	}
	if c.IsStandbyCluster() {
		return nil, errBrowser{errors.New("this is a DR site: open the database browser on its primary site")}
	}
	primary, _, _, err := s.primaryNode(ctx, c)
	if err != nil {
		return nil, err
	}
	conn, err := s.Connect(c)
	if err != nil {
		return nil, err
	}
	t := &browserTarget{s: s, c: c, version: row.Version, primary: primary, node: primary, conn: conn}
	if node != "" {
		for _, n := range dbNames(c) {
			if n == node {
				t.node = node
				return t, nil
			}
		}
		return nil, errBrowser{fmt.Errorf("%q is not a database server of this cluster", node)}
	}
	return t, nil
}

func (t *browserTarget) agent(node string) (browserNode, error) {
	n, ok := t.conn.Nodes[node].(browserNode)
	if !ok {
		return nil, fmt.Errorf("the agent on %s does not support the database browser; update it", node)
	}
	return n, nil
}

func randomPassword() (string, error) {
	b := make([]byte, 24)
	_, err := rand.Read(b)
	return base64.RawURLEncoding.EncodeToString(b), err
}

// login returns the password of the read or write role, after creating or
// refreshing the roles on the primary when that is due.
func (t *browserTarget) login(ctx context.Context, write, force bool) (string, error) {
	l := t.s.browser.login(t.c.Name)
	l.mu.Lock()
	defer l.mu.Unlock()
	if force || time.Since(l.refreshed) > browserRefresh {
		read, wr, made := l.read, l.write, l.made
		if read == "" || time.Since(made) > browserPasswordAge {
			var err1, err2 error
			read, err1 = randomPassword()
			wr, err2 = randomPassword()
			if err := errors.Join(err1, err2); err != nil {
				return "", err
			}
			made = time.Now()
		}
		rv, err := scram.Verifier(read)
		if err != nil {
			return "", err
		}
		wv, err := scram.Verifier(wr)
		if err != nil {
			return "", err
		}
		n, err := t.agent(t.primary)
		if err != nil {
			return "", err
		}
		if err := n.BrowseRoles(ctx, agent.BrowseRoles{Read: rv, Write: wv}); err != nil {
			return "", fmt.Errorf("the browser's database roles could not be prepared on %s: %w", t.primary, err)
		}
		l.read, l.write, l.made, l.refreshed = read, wr, made, time.Now()
	}
	if write {
		return l.write, nil
	}
	return l.read, nil
}

// with signs in and runs fn. A replica learns a new password by replication,
// so a refused sign-in is tried again; the last try sets the roles anew, for
// a primary that lost them (a restore).
func (t *browserTarget) with(ctx context.Context, db string, write bool, fn func(browserNode, agent.BrowseLogin) error) error {
	n, err := t.agent(t.node)
	if err != nil {
		return err
	}
	for try := 0; ; try++ {
		pw, err := t.login(ctx, write, try == 2)
		if err != nil {
			return err
		}
		err = fn(n, agent.BrowseLogin{Port: t.c.Network.Ports.Postgres, Password: pw, Database: db})
		if err == nil || !strings.Contains(err.Error(), "28P01") || try == 3 {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func writeBrowserErr(w http.ResponseWriter, err error) {
	var bad errBrowser
	if errors.As(err, &bad) {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	// The agent client puts its request line before PostgreSQL's message.
	if m := err.Error(); strings.HasPrefix(m, "agent ") {
		if _, msg, ok := strings.Cut(m, "422 Unprocessable Entity: "); ok {
			writeErr(w, http.StatusUnprocessableEntity, errors.New(msg))
			return
		}
		if strings.Contains(m, "404 Not Found") {
			writeErr(w, http.StatusNotImplemented, errors.New("the agent on this server is older than the database browser; update it"))
			return
		}
	}
	writeStoreErr(w, err)
}

func browserBody(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return false
	}
	return true
}

func browserReason(w http.ResponseWriter, r *http.Request) (string, bool) {
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
	}
	return reason, reason != ""
}

func shorten(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return strings.ToValidUTF8(s[:n], "") + "..."
}

func outcome(err error) string {
	if err != nil {
		return "failed: " + shorten(err.Error(), 500)
	}
	return "ok"
}

// browseCatalog answers the catalog reads. Names and sizes are not audited;
// rows and statements are.
func (s *Server) browseCatalog(what string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		db := q.Get("db")
		if what == "databases" {
			db = "postgres"
		}
		t, err := s.browserTarget(r.Context(), r.PathValue("name"), q.Get("node"))
		if err != nil {
			writeBrowserErr(w, err)
			return
		}
		var out json.RawMessage
		err = t.with(r.Context(), db, false, func(n browserNode, l agent.BrowseLogin) (err error) {
			out, err = n.Browse(r.Context(), agent.BrowseRead{Login: l, What: what, Schema: q.Get("schema"), Table: q.Get("table")})
			return err
		})
		if err != nil {
			writeBrowserErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"node": t.node, "primary": t.primary, "nodes": dbNames(t.c), what: out})
	}
}

func (s *Server) browseRows(w http.ResponseWriter, r *http.Request) {
	var req BrowserRowsRequest
	if !browserBody(w, r, &req) {
		return
	}
	if req.Limit == 0 {
		req.Limit = 100
	}
	q := agent.BrowseRows{Schema: req.Schema, Table: req.Table, Sort: req.Sort, Desc: req.Desc, Filters: req.Filters, Limit: req.Limit, Offset: req.Offset}
	if _, _, err := agent.RowsSQL(q); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	t, err := s.browserTarget(r.Context(), r.PathValue("name"), r.URL.Query().Get("node"))
	if err != nil {
		writeBrowserErr(w, err)
		return
	}
	var res *agent.BrowseResult
	err = t.with(r.Context(), req.Database, false, func(n browserNode, l agent.BrowseLogin) (err error) {
		q.Login = l
		res, err = n.Rows(r.Context(), q)
		return err
	})
	filters, _ := json.Marshal(req.Filters)
	s.browserAudit(r, t, "db.rows", fmt.Sprintf("db=%s table=%s.%s offset=%d filters=%s: %s", req.Database, req.Schema, req.Table, req.Offset, filters, outcome(err)))
	if err != nil {
		writeBrowserErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

// browserAudit records an action even when the browser window was closed.
func (s *Server) browserAudit(r *http.Request, t *browserTarget, action, detail string) {
	if err := s.Store.Audit(context.WithoutCancel(r.Context()), actor(r), action, t.c.Name, "node="+t.node+" "+detail); err != nil && s.Log != nil {
		s.Log.Warn("audit", "err", err)
	}
}

func (s *Server) browseQuery(w http.ResponseWriter, r *http.Request)   { s.runSQL(w, r, false) }
func (s *Server) browseExecute(w http.ResponseWriter, r *http.Request) { s.runSQL(w, r, true) }

func (s *Server) runSQL(w http.ResponseWriter, r *http.Request, write bool) {
	reason, node, action := "", r.URL.Query().Get("node"), "db.query"
	if write {
		var ok bool
		if reason, ok = browserReason(w, r); !ok {
			return
		}
		node, action = "", "db.execute" // writes go to the primary
	}
	var req BrowserQueryRequest
	if !browserBody(w, r, &req) {
		return
	}
	if req.MaxRows == 0 {
		req.MaxRows = 500
	}
	if req.TimeoutSec == 0 {
		req.TimeoutSec = 30
	}
	t, err := s.browserTarget(r.Context(), r.PathValue("name"), node)
	if err != nil {
		writeBrowserErr(w, err)
		return
	}
	sql := fmt.Sprintf("db=%s sql=%q", req.Database, shorten(req.SQL, browserAuditSQL))
	if write {
		// Before it runs: a change without a trace is not accepted.
		if err := s.Store.Audit(r.Context(), actor(r), action+".start", t.c.Name, "node="+t.node+" "+sql+" reason="+reason); err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
	}
	var res *agent.BrowseResult
	err = t.with(r.Context(), req.Database, write, func(n browserNode, l agent.BrowseLogin) (err error) {
		res, err = n.Query(r.Context(), agent.BrowseQuery{Login: l, SQL: req.SQL, Write: write, MaxRows: req.MaxRows, TimeoutSec: req.TimeoutSec})
		return err
	})
	detail := sql + ": " + outcome(err)
	if err == nil {
		detail = fmt.Sprintf("%s: %s, %d rows shown, %d ms", sql, res.Command, len(res.Rows), res.DurationMS)
	}
	s.browserAudit(r, t, action, detail)
	if err != nil {
		writeBrowserErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) browseEdit(w http.ResponseWriter, r *http.Request) {
	reason, ok := browserReason(w, r)
	var req BrowserEditRequest
	if !ok || !browserBody(w, r, &req) {
		return
	}
	for _, c := range req.Changes {
		if _, _, err := agent.ChangeSQL(req.Schema, req.Table, c); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
	}
	t, err := s.browserTarget(r.Context(), r.PathValue("name"), "")
	if err != nil {
		writeBrowserErr(w, err)
		return
	}
	changes, _ := json.Marshal(req.Changes)
	detail := fmt.Sprintf("db=%s table=%s.%s changes=%s", req.Database, req.Schema, req.Table, shorten(string(changes), browserAuditSQL))
	if err := s.Store.Audit(r.Context(), actor(r), "db.edit.start", t.c.Name, "node="+t.node+" "+detail+" reason="+reason); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	saved := 0
	err = t.with(r.Context(), req.Database, true, func(n browserNode, l agent.BrowseLogin) (err error) {
		saved, err = n.Edit(r.Context(), agent.BrowseEdit{Login: l, Schema: req.Schema, Table: req.Table, Changes: req.Changes})
		return err
	})
	s.browserAudit(r, t, "db.edit", fmt.Sprintf("db=%s table=%s.%s saved=%d: %s", req.Database, req.Schema, req.Table, saved, outcome(err)))
	if err != nil {
		writeBrowserErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"saved": saved})
}

// longTableOps run as jobs; the others finish within the lock timeout.
var longTableOps = map[string]bool{"analyze": true, "vacuum": true, "create_index": true, "drop_index": true, "reindex": true, "drop_old": true}

// waitTableOp runs an operation on the primary and waits for its end.
func (t *browserTarget) waitTableOp(ctx context.Context, op agent.TableOp) error {
	n, err := t.agent(t.primary)
	if err != nil {
		return err
	}
	_, err = t.wait(ctx, n, func() (*agent.TableOpRun, error) { return n.StartTableOp(ctx, op) })
	return err
}

// wait starts work on the primary, follows it to its end and returns what it
// printed.
func (t *browserTarget) wait(ctx context.Context, n browserNode, start func() (*agent.TableOpRun, error)) (string, error) {
	run, err := start()
	for fails := 0; err == nil && run.Running; {
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("still running on %s: %w", t.primary, ctx.Err())
		case <-time.After(2 * time.Second):
		}
		next, perr := n.TableOpRun(ctx, run.ID)
		switch {
		case perr == nil:
			run, fails = next, 0
		case strings.Contains(perr.Error(), "422 ") || fails >= 30:
			err = perr // the agent no longer knows it, or stays away for a minute
		default:
			fails++
		}
	}
	if err != nil {
		return "", err
	}
	if run.Error != "" {
		return "", errors.New(run.Error)
	}
	return run.Output, nil
}

func (s *Server) tableSlot(c, db, schema, table string) string {
	return strings.Join([]string{c, "table", db, schema, table}, "\x00")
}

func (s *Server) startTableJob(w http.ResponseWriter, r *http.Request, t *browserTarget, slot, kind, reason string, run func(ctx context.Context, job func() string, emit func(orchestrator.Event)) error) {
	ids := make(chan string, 1)
	job := sync.OnceValue(func() string { return <-ids })
	id, err := s.launchJobIn(r.Context(), slot, actor(r), kind, t.c.Name, t.version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		return t.primary, run(ctx, job, emit)
	})
	var busy errBusy
	if errors.As(err, &busy) {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "another operation is already running on this table", "job": busy.job})
		return
	}
	ids <- id
	w.Header().Set("Location", "/api/v1/jobs/"+id)
	writeJSON(w, http.StatusAccepted, map[string]any{"job": id, "version": t.version})
}

func (s *Server) browseTableOp(w http.ResponseWriter, r *http.Request) {
	reason, ok := browserReason(w, r)
	var op agent.TableOp
	if !ok || !browserBody(w, r, &op) {
		return
	}
	if op.Op == "compress_chunk" || op.Op == "decompress_chunk" {
		writeErr(w, http.StatusBadRequest, errors.New("use the compression route, which checks the disk space"))
		return
	}
	t, err := s.browserTarget(r.Context(), r.PathValue("name"), "")
	if err != nil {
		writeBrowserErr(w, err)
		return
	}
	args, _ := json.Marshal(op)
	if longTableOps[op.Op] {
		what := op.Op + " on " + op.Schema + "." + op.Table + " in " + op.Database
		s.startTableJob(w, r, t, s.tableSlot(t.c.Name, op.Database, op.Schema, op.Table), "table."+op.Op, reason+" "+string(args), func(ctx context.Context, _ func() string, emit func(orchestrator.Event)) error {
			emit(orchestrator.Event{Stage: "table", Node: t.primary, Status: orchestrator.Started, Detail: what})
			err := t.holdSlow(ctx, op, nil)
			if err == nil {
				err = t.waitTableOp(ctx, op)
			}
			if err != nil {
				emit(orchestrator.Event{Stage: "table", Node: t.primary, Status: orchestrator.Failed, Detail: err.Error()})
				return err
			}
			emit(orchestrator.Event{Stage: "table", Node: t.primary, Status: orchestrator.OK, Detail: what})
			return nil
		})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	err = t.waitTableOp(ctx, op)
	s.browserAudit(r, t, "table."+op.Op, fmt.Sprintf("%s: %s reason=%s", args, outcome(err), reason))
	if err != nil {
		if !strings.HasPrefix(err.Error(), "agent ") {
			writeErr(w, http.StatusUnprocessableEntity, err)
			return
		}
		writeBrowserErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "primary": t.primary})
}

func (s *Server) browseStop(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("job")
	j, ok := s.jobs.get(id)
	if !ok || j.Cluster != r.PathValue("name") || !strings.HasPrefix(j.Kind, "table.") {
		writeErr(w, http.StatusNotFound, errors.New("no such table job"))
		return
	}
	s.browser.mu.Lock()
	if s.browser.stop == nil {
		s.browser.stop = map[string]bool{}
	}
	if j.Running {
		s.browser.stop[id] = true
	}
	s.browser.mu.Unlock()
	_ = s.Store.Audit(r.Context(), actor(r), "table.stop", j.Cluster, "job "+id)
	writeJSON(w, http.StatusOK, map[string]bool{"stopping": j.Running})
}

type browserChunk struct {
	Schema     string `json:"schema"`
	Name       string `json:"name"`
	Compressed bool   `json:"compressed"`
	Open       bool   `json:"open"`
	AgeSeconds *int64 `json:"age_seconds"`
	Size       int64  `json:"size_bytes"`
	Before     *int64 `json:"before_bytes"`
}

// pickChunks selects the chunks of a request, in the order given (oldest first).
func pickChunks(all []browserChunk, req BrowserCompressionRequest) []browserChunk {
	want := map[string]bool{}
	for _, n := range req.Chunks {
		want[n] = true
	}
	compress := req.Action == "compress"
	var out []browserChunk
	for i, k := range all {
		// Integer time columns have no "now": their newest chunk is the open one.
		open := k.Open || (k.AgeSeconds == nil && i == len(all)-1)
		switch {
		case k.Compressed == compress, compress && open:
			continue
		case len(want) > 0:
			if !want[k.Name] {
				continue
			}
		case req.OlderThanDays > 0 && (k.AgeSeconds == nil || *k.AgeSeconds < int64(req.OlderThanDays)*86400):
			continue
		}
		out = append(out, k)
	}
	return out
}

// needBytes is the space a chunk may take on every database server while
// both of its forms exist, with a tenth on top for WAL and indexes.
func (k browserChunk) needBytes() uint64 {
	n := k.Size
	if k.Compressed && k.Before != nil {
		n = *k.Before
	}
	return uint64(n + n/10)
}

// checkSpace makes sure every database server keeps a tenth of its disk free
// after need more bytes. Replicas write the same data.
func (t *browserTarget) checkSpace(ctx context.Context, need uint64) error {
	for _, name := range dbNames(t.c) {
		n, err := t.agent(name)
		if err != nil {
			return err
		}
		u, err := n.DataSpace(ctx)
		if err != nil && weakReplica(t.c, name) {
			continue // its link may be down for a while; the work does not wait for it
		}
		if err != nil {
			return fmt.Errorf("the free space on %s could not be read: %w", name, err)
		}
		if u.AvailBytes < need+u.SizeBytes/10 {
			return fmt.Errorf("not enough free space on %s: the next chunk may need %s and %s are free (a tenth of the disk stays free)", name, gib(need), gib(u.AvailBytes))
		}
	}
	return nil
}

func gib(n uint64) string { return fmt.Sprintf("%.1f GB", float64(n)/(1<<30)) }

func (s *Server) browseCompression(w http.ResponseWriter, r *http.Request) {
	reason, ok := browserReason(w, r)
	var req BrowserCompressionRequest
	if !ok || !browserBody(w, r, &req) {
		return
	}
	if (req.Action != "compress" && req.Action != "decompress") || req.OlderThanDays < 0 || req.PolicyDays < 0 {
		writeErr(w, http.StatusBadRequest, errors.New("action must be compress or decompress, and the days 0 or more"))
		return
	}
	t, err := s.browserTarget(r.Context(), r.PathValue("name"), "")
	if err != nil {
		writeBrowserErr(w, err)
		return
	}
	ts, ok := t.conn.Nodes[t.primary].(timescaleNode)
	if !ok {
		writeErr(w, http.StatusNotImplemented, errors.New("the agent of the primary cannot run TimescaleDB operations"))
		return
	}
	enable := agent.TSOp{Database: req.Database, Op: "enable_compression", Schema: req.Schema, Table: req.Table, SegmentBy: req.SegmentBy, OrderBy: req.OrderBy}
	if _, err := agent.TimescaleOpSQL(enable); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	args, _ := json.Marshal(req)
	slot := s.tableSlot(t.c.Name, req.Database, req.Schema, req.Table)
	s.startTableJob(w, r, t, slot, "table."+req.Action, reason+" "+string(args), func(ctx context.Context, job func() string, emit func(orchestrator.Event)) error {
		ev := func(st orchestrator.Status, f string, a ...any) {
			emit(orchestrator.Event{Stage: req.Action, Node: t.primary, Status: st, Detail: fmt.Sprintf(f, a...)})
		}
		err := t.compression(ctx, ts, req, enable, func() bool { return s.browser.stopped(job()) }, ev)
		if err != nil {
			ev(orchestrator.Failed, "%s", err.Error())
		}
		return err
	})
}

// keepCompressing sets the compression half of the table's lifetime and
// leaves its retention as it is.
func keepCompressing(ctx context.Context, ts timescaleNode, req BrowserCompressionRequest) error {
	n, ok := ts.(lifetimeNode)
	if !ok {
		return errors.New("the agent of the primary is too old for it, update it")
	}
	want := agent.LifetimeRequest{Database: req.Database, Schema: req.Schema, Table: req.Table, CompressAfter: fmt.Sprintf("%d days", req.PolicyDays)}
	now, err := n.LifetimePreview(ctx, want)
	if err != nil {
		return err
	}
	want.DropAfter = now.DropAfter
	return n.SetLifetime(ctx, want)
}

// compression works through the chunks one at a time: each is its own
// transaction, so other work on the table waits for one chunk at most and
// the job can stop, or fail, without losing what is done.
func (t *browserTarget) compression(ctx context.Context, ts timescaleNode, req BrowserCompressionRequest, enable agent.TSOp, stopped func() bool, ev func(orchestrator.Status, string, ...any)) error {
	get := func(what string, out any) error {
		var raw json.RawMessage
		err := t.with(ctx, req.Database, false, func(n browserNode, l agent.BrowseLogin) (err error) {
			raw, err = n.Browse(ctx, agent.BrowseRead{Login: l, What: what, Schema: req.Schema, Table: req.Table})
			return err
		})
		if err != nil {
			return err
		}
		return json.Unmarshal(raw, out)
	}
	var table struct {
		Hypertable *struct {
			Enabled bool `json:"compression_enabled"`
		} `json:"hypertable"`
	}
	if err := get("table", &table); err != nil {
		return err
	}
	if table.Hypertable == nil {
		return fmt.Errorf("%s.%s is not a hypertable: TimescaleDB compresses only hypertables", req.Schema, req.Table)
	}
	var all []browserChunk
	if err := get("chunks", &all); err != nil {
		return err
	}
	todo := pickChunks(all, req)
	every := len(todo)/100 + 1
	chunkOp := func(k browserChunk) agent.TableOp {
		return agent.TableOp{Database: req.Database, Schema: req.Schema, Table: req.Table, Op: req.Action + "_chunk", ChunkIn: k.Schema, Chunk: k.Name, SlowOK: req.SlowOK}
	}
	var rate *agent.SyncRate
	if len(todo) > 0 {
		// The largest chunk decides before anything is changed.
		largest := slices.MaxFunc(todo, func(a, b browserChunk) int { return cmp.Compare(a.needBytes(), b.needBytes()) })
		n, ok := t.conn.Nodes[t.primary].(slowNode)
		if !ok {
			return fmt.Errorf("the agent of the primary %s cannot measure the synchronous replica; update it", t.primary)
		}
		var err error
		if rate, err = n.SyncRate(ctx); err != nil {
			return slowErr(t.primary, err)
		}
		if err := t.holdSlow(ctx, chunkOp(largest), rate); err != nil {
			return fmt.Errorf("nothing was changed: %w", err)
		}
	}
	policy := agent.TSOp{Database: req.Database, Schema: req.Schema, Table: req.Table}
	if req.Action == "compress" && !table.Hypertable.Enabled {
		if err := retryLock(ctx, "the table", ev, func() error { return ts.TimescaleOp(ctx, enable) }); err != nil {
			return err
		}
		ev(orchestrator.OK, "compression set up (segment by %q, order by %q)", strings.Join(req.SegmentBy, ", "), req.OrderBy)
	}
	if req.Action == "decompress" && req.RemovePolicy {
		policy.Op = "remove_compression_policy"
		if err := retryLock(ctx, "the table", ev, func() error { return ts.TimescaleOp(ctx, policy) }); err != nil {
			return err
		}
		ev(orchestrator.OK, "automatic compression removed")
	}

	for i, k := range todo {
		if stopped() {
			return fmt.Errorf("stopped on request after %d of %d chunks", i, len(todo))
		}
		if err := t.checkSpace(ctx, k.needBytes()); err != nil {
			return err
		}
		if err := t.waitWAL(ctx, stopped, ev); err != nil {
			return fmt.Errorf("%w; %d of %d chunks are done", err, i, len(todo))
		}
		if i%every == 0 {
			ev(orchestrator.Started, "chunk %d of %d: %s", i+1, len(todo), k.Name)
		}
		op := chunkOp(k)
		if err := t.holdSlow(ctx, op, rate); err != nil {
			return fmt.Errorf("%w; %d of %d chunks are done", err, i, len(todo))
		}
		if err := retryLock(ctx, k.Name, ev, func() error { return t.waitTableOp(ctx, op) }); err != nil {
			return fmt.Errorf("%s (%d of %d chunks are done): %w", k.Name, i, len(todo), err)
		}
	}
	ev(orchestrator.OK, "%d chunks done", len(todo))
	if req.Action == "compress" && req.PolicyDays > 0 {
		if err := keepCompressing(ctx, ts, req); err != nil {
			return fmt.Errorf("the chunks are compressed, but automatic compression was not turned on: %w", err)
		}
		ev(orchestrator.OK, "chunks older than %d days will be compressed automatically", req.PolicyDays)
	}
	return nil
}
