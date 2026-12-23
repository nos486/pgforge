package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/catalog"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/store"
)

// Four-eyes (plan §14): destructive operations wait for a second user with
// the approve permission. The request is stored as it was sent; on approval
// it runs in the requester's name, so the audit log shows both people.
//
// Four-eyes is active once at least two enabled users can approve on the
// clusters a request acts on (in general, for shared things); with
// fewer there is no second person and requests run directly (the audit log
// says so). PITR in-place restore has its own approval flow (pitr.go).

// fourEyesRule decides whether a request needs approval and summarizes it.
type fourEyesRule func(s *Server, r *http.Request, body []byte) (need bool, summary string)

func always(summary string) fourEyesRule {
	return func(s *Server, r *http.Request, _ []byte) (bool, string) {
		return true, summary + " " + r.PathValue("name")
	}
}

// fourEyesRules lists the routes that may need a second approver. Other
// features add their destructive routes here.
var fourEyesRules = map[string]fourEyesRule{
	"POST /api/v1/clusters/{name}/remove": func(_ *Server, r *http.Request, body []byte) (bool, string) {
		var b removeBody
		_ = json.Unmarshal(body, &b)
		what := "remove from PGForge (servers and backups stay) the cluster " + r.PathValue("name")
		if b.AcceptRunning {
			what += ", also if it runs"
		}
		return true, what
	},
	"DELETE /api/v1/clusters/{name}/nodes/{node}": func(s *Server, r *http.Request, _ []byte) (bool, string) {
		return true, "remove node " + r.PathValue("node") + " from " + r.PathValue("name")
	},
	"POST /api/v1/clusters/{name}/nodes/{node}/replace": func(s *Server, r *http.Request, _ []byte) (bool, string) {
		return true, "replace node " + r.PathValue("node") + " of " + r.PathValue("name")
	},
	"PUT /api/v1/clusters/{name}/etcd": always("change the etcd members of"),
	"POST /api/v1/clusters/{name}/update": func(s *Server, r *http.Request, body []byte) (bool, string) {
		var req UpdateRequest
		_ = json.Unmarshal(body, &req)
		switch {
		case req.Bundle != "":
			return true, "rolling image update of " + r.PathValue("name") + " from bundle " + req.Bundle
		case req.ToVersion > 0:
			return true, fmt.Sprintf("roll %s back to the images of version %d", r.PathValue("name"), req.ToVersion)
		}
		return true, "resume the image update of " + r.PathValue("name")
	},
	"POST /api/v1/clusters/{name}/update/extensions": always("ALTER EXTENSION ... UPDATE (no way back to the previous images) on"),
	// A failover drill on a cluster not marked chaos.non_production (chaos.go).
	"POST /api/v1/clusters/{name}/drills": drillFourEyes,
	"POST /api/v1/clusters/{name}/upgrade": func(s *Server, r *http.Request, body []byte) (bool, string) {
		var b upgradeBody
		_ = json.Unmarshal(body, &b)
		return true, fmt.Sprintf("upgrade %s to PostgreSQL %d", r.PathValue("name"), b.To)
	},
	"POST /api/v1/registry/images/trust": func(s *Server, r *http.Request, body []byte) (bool, string) {
		var b imageRefBody
		_ = json.Unmarshal(body, &b)
		return true, "trust the unsigned image " + b.Repo + ":" + b.Tag
	},
	"POST /api/v1/clusters/{name}/browser/table": func(_ *Server, r *http.Request, body []byte) (bool, string) {
		var op agent.TableOp
		_ = json.Unmarshal(body, &op)
		return op.Op == "drop_old", fmt.Sprintf("delete the old copy %s.%s in %s of %s", op.Schema, op.Table, op.Database, r.PathValue("name"))
	},
	"POST /api/v1/registry/retention": func(s *Server, r *http.Request, body []byte) (bool, string) {
		var b struct {
			Keep   int  `json:"keep"`
			DryRun bool `json:"dry_run"`
		}
		_ = json.Unmarshal(body, &b)
		return !b.DryRun, fmt.Sprintf("delete registry images beyond the newest %d per repository", b.Keep)
	},
	"POST /api/v1/clusters/{name}/logical/{server}/{id}/restore": func(s *Server, r *http.Request, body []byte) (bool, string) {
		var b logicalRestoreBody
		_ = json.Unmarshal(body, &b)
		return b.Mode != agent.RestoreCopy, "restore backup " + r.PathValue("id") + " over the live data of " + r.PathValue("name")
	},
	"DELETE /api/v1/clusters/{name}/logical/{server}/{id}": func(s *Server, r *http.Request, _ []byte) (bool, string) {
		return true, "delete backup " + r.PathValue("id") + " of " + r.PathValue("name") + " on " + r.PathValue("server")
	},
	"POST /api/v1/clusters/{name}/upgrade/rollback": always("roll back the major upgrade of (writes since the upgrade are lost)"),
	"POST /api/v1/clusters/{name}/secrets/{secret}/rotate": func(s *Server, r *http.Request, _ []byte) (bool, string) {
		if r.PathValue("secret") == "all" {
			return true, "rotate every managed secret of " + r.PathValue("name")
		}
		return false, ""
	},
	"POST /api/v1/clusters/{name}/certs/reissue": func(s *Server, r *http.Request, body []byte) (bool, string) {
		var req ReissueRequest
		if json.Unmarshal(body, &req) == nil && req.All {
			return true, "re-issue every certificate of " + r.PathValue("name")
		}
		return false, ""
	},
	"POST /api/v1/controller/standbys": func(s *Server, r *http.Request, body []byte) (bool, string) {
		var req struct {
			Name string `json:"name"`
		}
		_ = json.Unmarshal(body, &req)
		return true, "register standby controller " + req.Name + " (it receives a copy of every secret and the CA)"
	},
	"POST /api/v1/clusters/{name}/dr/promote":    always("promote the DR site (the primary site is given up; unreceived writes are lost)"),
	"POST /api/v1/clusters/{name}/dr/failback":   always("fail back (set aside the data and rebuild as a standby of the new primary site)"),
	"POST /api/v1/clusters/{name}/dr/replaced":   always("stop or release the site that a DR site replaced:"),
	"POST /api/v1/clusters/{name}/dr/drop-copy":  always("delete data that a DR rebuild set aside"),
	"POST /api/v1/clusters/{name}/dr/finish":     always("end the role change with the DR site that stopped in between"),
	"POST /api/v1/clusters/{name}/dr/rebuild":    always("rebuild the DR site from its primary site (local data is set aside)"),
	"POST /api/v1/clusters/{name}/dr/switchover": always("switch the primary to the DR site (planned; writes stop during the switch)"),
	"POST /api/v1/clusters/{name}/dr/drills": func(s *Server, r *http.Request, body []byte) (bool, string) {
		var b drillBody
		_ = json.Unmarshal(body, &b)
		if b.Mode == "switchover" {
			return true, "run a switchover DR drill on " + r.PathValue("name") + " (switch to the DR site and back; writes stop twice)"
		}
		return false, ""
	},
	"POST /api/v1/clusters/{name}/members/{member}/reinit": func(s *Server, r *http.Request, _ []byte) (bool, string) {
		return true, "reinitialize " + r.PathValue("member") + " of " + r.PathValue("name") + " from the primary"
	},
	"POST /api/v1/clusters/{name}/objects/drop": func(s *Server, r *http.Request, body []byte) (bool, string) {
		var req struct {
			Kind, Name, Database string
			Cascade              bool
		}
		_ = json.Unmarshal(body, &req)
		if req.Kind == "database" || req.Cascade {
			what := "drop " + req.Kind + " " + req.Name
			if req.Cascade {
				what += " with CASCADE"
			}
			return true, what + " on " + r.PathValue("name")
		}
		return false, ""
	},
	"POST /api/v1/clusters/{name}/moves/{database}": func(s *Server, r *http.Request, body []byte) (bool, string) {
		var a moveAction
		_ = json.Unmarshal(body, &a)
		if a.Action != "drop_old" {
			return false, ""
		}
		what := "drop the old copy of database " + r.PathValue("database") + ", which moved to or from " + r.PathValue("name")
		if a.WithoutBackup {
			what += " (a missing backup of the new one is accepted)"
		}
		return true, what
	},
	"POST /api/v1/clusters/{name}/extensions":        addExtensionFourEyes,
	"POST /api/v1/clusters/{name}/extensions/remove": removeExtensionFourEyes,
	// A retention policy deletes data for good (lifetime.go).
	"POST /api/v1/clusters/{name}/timescale/lifetime": lifetimeFourEyes,
	"POST /api/v1/clusters/{name}/config/apply": func(s *Server, r *http.Request, body []byte) (bool, string) {
		var cs ChangeSet
		if json.Unmarshal(body, &cs) != nil {
			return false, ""
		}
		old, cur, _, err := s.configTarget(r.Context(), r.PathValue("name"), cs)
		if err != nil {
			return false, ""
		}
		return dangerous(pgconfig.Diff(old, cur, s.Catalogs[cur.PGMajor]), r.PathValue("name"))
	},
	"POST /api/v1/clusters/{name}/apply": func(s *Server, r *http.Request, _ []byte) (bool, string) {
		name := r.PathValue("name")
		row, err := s.Store.GetCluster(r.Context(), name)
		if err != nil {
			return false, ""
		}
		v := row.Version
		if q := r.URL.Query().Get("version"); q != "" {
			if v, err = strconv.Atoi(q); err != nil {
				return false, ""
			}
		}
		// What runs decides, not the version before: a dangerous setting may
		// have been saved several versions ago.
		from, err := s.appliedVersion(r.Context(), name)
		if err != nil || from == 0 {
			from = v - 1
		}
		if from < 1 {
			return false, ""
		}
		cv, err1 := s.Store.GetVersion(r.Context(), name, v)
		pv, err2 := s.Store.GetVersion(r.Context(), name, from)
		if err1 != nil || err2 != nil {
			return false, ""
		}
		cur, _, err1 := parseSpec(strings.NewReader(cv.Spec))
		prev, _, err2 := parseSpec(strings.NewReader(pv.Spec))
		if err1 != nil || err2 != nil {
			return false, ""
		}
		need, what := dangerous(pgconfig.Diff(prev, cur, s.Catalogs[cur.PGMajor]), name)
		if x, err := s.serverChangeTo(r.Context(), name, cur); err == nil && x != nil && !x.change.OnlyAdds() {
			what = strings.TrimPrefix(what+"; change the servers of "+name+": "+x.change.String(), "; ")
			need = true
		}
		return need, what
	},
}

// dryRunRoutes answer dry_run=1 without changing anything, so those requests
// need no second person. Every other route ignores the parameter.
var dryRunRoutes = map[string]bool{
	"DELETE /api/v1/clusters/{name}/nodes/{node}":       true,
	"POST /api/v1/clusters/{name}/nodes/{node}/replace": true,
	"PUT /api/v1/clusters/{name}/etcd":                  true,
	"POST /api/v1/clusters/{name}/drills":               true,
	"POST /api/v1/clusters/{name}/dr/promote":           true,
	"POST /api/v1/clusters/{name}/dr/failback":          true,
	"POST /api/v1/clusters/{name}/dr/rebuild":           true,
	"POST /api/v1/clusters/{name}/dr/switchover":        true,
	"POST /api/v1/clusters/{name}/dr/drills":            true,
	"POST /api/v1/clusters/{name}/extensions":           true,
	"POST /api/v1/clusters/{name}/apply":                true,
}

// dangerous reports four-eyes settings in a configuration plan.
func dangerous(p pgconfig.Plan, cluster string) (bool, string) {
	var names []string
	for _, c := range p.Changes {
		if c.Danger == catalog.DangerFourEyes {
			names = append(names, c.Name+" = "+c.After)
		}
	}
	if len(names) == 0 {
		return false, ""
	}
	return true, "dangerous settings on " + cluster + ": " + strings.Join(names, ", ")
}

type approvedKey struct{}

// fourEyesActive reports whether a second approver exists for a request
// that acts on these clusters (none: on something shared).
func (s *Server) fourEyesActive(ctx context.Context, clusters ...string) bool {
	users, err := s.Store.Users(ctx)
	if err != nil {
		return false
	}
	n := 0
	for i := range users {
		if !users[i].Disabled && userPrincipal(&users[i], "").CanAll(PermApprove, clusters) {
			n++
		}
	}
	return n >= 2
}

// keptHeaders are replayed with an approved request.
var keptHeaders = []string{"Content-Type", "If-Match", "X-PGForge-Reason"}

// holdForApproval stores a request that needs a second person and answers
// 202. It returns false when the request may run now.
func (s *Server) holdForApproval(w http.ResponseWriter, r *http.Request, p *Principal, pattern string) bool {
	rule, ok := fourEyesRules[pattern]
	if !ok || r.Context().Value(approvedKey{}) != nil || dryRunRoutes[pattern] && r.URL.Query().Get("dry_run") == "1" {
		return false
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20+1))
	if err != nil || len(body) > 1<<20 {
		writeErr(w, http.StatusRequestEntityTooLarge, errors.New("request body too large"))
		return true
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	need, summary := rule(s, r, body)
	r.Body = io.NopCloser(bytes.NewReader(body))
	if !need {
		return false
	}
	var clusters []string
	if scopeOf(pattern) == scopeCluster {
		peers, err := s.peerClusters(r, pattern)
		if err != nil {
			writeStoreErr(w, err)
			return true
		}
		clusters = append([]string{r.PathValue("name")}, peers...)
	}
	if !s.fourEyesActive(r.Context(), clusters...) {
		_ = s.Store.Audit(r.Context(), actor(r), "approval.skipped", r.Method+" "+r.URL.Path,
			"four-eyes inactive (fewer than two approvers): "+summary)
		return false
	}
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return true
	}
	h := map[string]string{}
	for _, k := range keptHeaders {
		if v := r.Header.Get(k); v != "" {
			h[k] = v
		}
	}
	h[kindKey] = p.Kind
	path := r.URL.Path
	if r.URL.RawQuery != "" {
		path += "?" + r.URL.RawQuery
	}
	a, err := s.Store.CreateApproval(r.Context(), store.Approval{Requester: actor(r), Method: r.Method, Path: path,
		Body: body, Headers: h, Reason: reason, Summary: summary})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return true
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"approval_required": true, "approval": a,
		"message": "a second person with the approve permission must approve this request"})
	return true
}

func (s *Server) listApprovals(w http.ResponseWriter, r *http.Request) {
	l, err := s.Store.Approvals(r.Context(), r.URL.Query().Get("status"), 0)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	l = slices.DeleteFunc(l, func(a store.Approval) bool { return !s.seesApproval(r, &a) })
	writeJSON(w, http.StatusOK, l)
}

func (s *Server) getApproval(w http.ResponseWriter, r *http.Request) {
	a, ok := s.visibleApproval(w, r)
	if !ok {
		return
	}
	out := map[string]any{"approval": a}
	if json.Valid(a.Body) {
		out["body"] = json.RawMessage(a.Body)
	}
	writeJSON(w, http.StatusOK, out)
}

func decisionErr(w http.ResponseWriter, err error) {
	if errors.Is(err, store.ErrConflict) {
		writeErr(w, http.StatusConflict, errors.New("the request was already decided, canceled or expired"))
		return
	}
	writeStoreErr(w, err)
}

// cancelApproval: the requester (or an admin) withdraws a pending request.
func (s *Server) cancelApproval(w http.ResponseWriter, r *http.Request) {
	a, ok := s.visibleApproval(w, r)
	if !ok {
		return
	}
	if a.Requester != actor(r) {
		cl, err := s.approvalClusters(r.Context(), a)
		if p := principalOf(r); !p.Can(PermAdmin) && (err != nil || !p.CanAll(PermAdmin, cl)) {
			writeErr(w, http.StatusForbidden, errors.New("only the requester or an admin can cancel"))
			return
		}
	}
	if err := s.Store.DecideApproval(r.Context(), a.ID, store.ApprovalCanceled, actor(r), ""); err != nil {
		decisionErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func decodeNote(r *http.Request) string {
	var req struct{ Note string }
	_ = json.NewDecoder(io.LimitReader(r.Body, 1<<12)).Decode(&req)
	return strings.TrimSpace(req.Note)
}

// secondPerson checks that the approver is a real user other than the
// requester.
func secondPerson(r *http.Request, a *store.Approval) error {
	p := principalOf(r)
	if p.Kind == "bootstrap" {
		return errors.New("the bootstrap token cannot approve; sign in as a user")
	}
	if p.User == a.Requester {
		return errors.New("you cannot approve your own request")
	}
	return nil
}

func (s *Server) reject(w http.ResponseWriter, r *http.Request) {
	a, ok := s.visibleApproval(w, r)
	if !ok {
		return
	}
	if err := errors.Join(secondPerson(r, a), s.mayDecide(r, a)); err != nil {
		writeErr(w, http.StatusForbidden, err)
		return
	}
	if err := s.Store.DecideApproval(r.Context(), a.ID, store.ApprovalRejected, actor(r), decodeNote(r)); err != nil {
		decisionErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// approve runs the held request in the requester's name and returns what it
// returned. The requester must still exist and still hold the permission.
func (s *Server) approve(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	a, ok := s.visibleApproval(w, r)
	if !ok {
		return
	}
	if err := errors.Join(secondPerson(r, a), s.mayDecide(r, a)); err != nil {
		writeErr(w, http.StatusForbidden, err)
		return
	}
	req, pattern, err := s.heldRequest(ctx, a)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	for k, v := range a.Headers {
		if k != kindKey {
			req.Header.Set(k, v)
		}
	}
	req.Header.Set("X-PGForge-Approved-By", actor(r))
	requester, err := s.principalFor(ctx, a.Requester, a.Headers[kindKey])
	if requester != nil && requester.Kind == "bootstrap" {
		req.Header.Set("X-PGForge-Actor", a.Requester)
	}
	if err != nil {
		writeErr(w, http.StatusConflict, fmt.Errorf("the requester %s can no longer run this: %w", a.Requester, err))
		return
	}
	if err := s.authorize(requester, req, pattern); err != nil {
		writeErr(w, http.StatusConflict, fmt.Errorf("the requester %s can no longer run this: %w", a.Requester, err))
		return
	}
	if err := s.Store.DecideApproval(ctx, a.ID, store.ApprovalApproved, actor(r), decodeNote(r)); err != nil {
		decisionErr(w, err)
		return
	}
	ctx = context.WithValue(withPrincipal(ctx, requester), approvedKey{}, a.ID)
	rec := &recorder{header: http.Header{}, code: http.StatusOK}
	s.api.ServeHTTP(rec, req.WithContext(ctx))
	res := strconv.Itoa(rec.code) + " " + strings.TrimSpace(truncate(rec.body.String(), 2000))
	if notNow(rec) {
		_ = s.Store.ReopenApproval(ctx, a.ID, res)
	} else {
		_ = s.Store.SetApprovalResult(ctx, a.ID, res)
	}
	for k, v := range rec.header {
		w.Header()[k] = v
	}
	w.WriteHeader(rec.code)
	_, _ = w.Write(rec.body.Bytes())
}

// notNow reports whether an approved request did not start because another
// operation runs or the servers do not answer. The approval is not used up.
func notNow(rec *recorder) bool {
	return rec.code == http.StatusServiceUnavailable ||
		rec.code == http.StatusConflict && strings.Contains(rec.body.String(), errBusy{}.Error())
}

// kindKey keeps the requester's principal kind with a held request; it is
// not replayed as a header.
const kindKey = "~kind"

// principalFor rebuilds the principal of a held request's requester.
func (s *Server) principalFor(ctx context.Context, name, kind string) (*Principal, error) {
	if kind == "bootstrap" {
		if !s.bootstrapAllowed(ctx) {
			return nil, errors.New("the bootstrap token is disabled")
		}
		return &Principal{User: "admin", Role: "admin", Kind: "bootstrap", Perms: Roles["admin"]}, nil
	}
	u, err := s.Store.GetUser(ctx, name)
	if err != nil {
		return nil, err
	}
	if u.Disabled {
		return nil, errors.New("the account is disabled")
	}
	return userPrincipal(u, "approved"), nil
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

// recorder captures the response of a replayed request.
type recorder struct {
	header http.Header
	code   int
	body   bytes.Buffer
	wrote  bool
}

func (r *recorder) Header() http.Header { return r.header }
func (r *recorder) Write(b []byte) (int, error) {
	r.wrote = true
	return r.body.Write(b)
}
func (r *recorder) WriteHeader(code int) {
	if !r.wrote {
		r.code, r.wrote = code, true
	}
}
