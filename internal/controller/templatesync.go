package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
	"github.com/nos486/pgforge/internal/tune"
)

// Template sync (plan §8b.6): a template marked shared is compared with
// every cluster of the same PostgreSQL major. For each cluster the panel
// shows whether planning the template would change anything, the diff, and
// a "plan onto cluster" that is the ordinary change set {"template": name}.
// Plans can be made for many clusters at once; applying stays one cluster
// at a time through POST /clusters/{name}/config/apply, with its own
// If-Match, reason, four-eyes rule and rolling restart.

// Sync states of a cluster against a template.
const (
	SyncInSync  = "in_sync" // the plan changes nothing
	SyncDiffers = "differs" // the plan changes parameters and could be applied
	SyncBlocked = "blocked" // the plan has problems (validation or plan blockers)
	SyncError   = "error"   // the plan could not be made
)

// SyncResult is one cluster compared with one template.
type SyncResult struct {
	Cluster     string            `json:"cluster"`
	BaseVersion int               `json:"base_version"`
	Status      string            `json:"status"`
	Changes     []pgconfig.Change `json:"changes"`
	Restart     bool              `json:"restart"`
	Problems    []string          `json:"problems,omitempty"`
	Error       string            `json:"error,omitempty"`
	// ChangeSet is the body that config/plan and config/apply take to
	// bring the cluster to the template.
	ChangeSet ChangeSet `json:"change_set"`
}

// templateSync plans one template onto one cluster without storing anything.
func (s *Server) templateSync(ctx context.Context, t store.Template, cluster string) SyncResult {
	res := SyncResult{Cluster: cluster, Changes: []pgconfig.Change{}, ChangeSet: ChangeSet{Template: t.Name}}
	old, cur, version, err := s.configTarget(ctx, cluster, res.ChangeSet)
	if err != nil {
		res.Status, res.Error = SyncError, err.Error()
		return res
	}
	res.BaseVersion = version
	plan := pgconfig.Diff(old, cur, s.Catalogs[cur.PGMajor])
	res.Changes, res.Restart = plan.Changes, plan.Restart
	if res.Changes == nil {
		res.Changes = []pgconfig.Change{}
	}
	if len(plan.Changes) == 0 {
		res.Status = SyncInSync
		return res
	}
	res.Problems = append(res.Problems, plan.Problems...)
	rep := s.report(ctx, cur)
	for _, f := range rep.Findings {
		if f.Severity == spec.Blocker {
			res.Problems = append(res.Problems, f.Message)
		}
	}
	for _, i := range rep.Params {
		if i.Level == tune.Blocker {
			res.Problems = append(res.Problems, i.Param+": "+i.Message)
		}
	}
	if plan.Blocked() || rep.Blocked {
		res.Status = SyncBlocked
	} else {
		res.Status = SyncDiffers
	}
	return res
}

// sameMajorClusters lists the clusters a template can be planned onto, and
// the others with their major, as far as the caller may see them.
func (s *Server) sameMajorClusters(r *http.Request, t store.Template) (same []string, other map[string]int, err error) {
	ctx := r.Context()
	rows, err := s.visibleClusters(r)
	if err != nil {
		return nil, nil, err
	}
	other = map[string]int{}
	for _, row := range rows {
		c, err := s.loadSpec(ctx, row.Name)
		if err != nil {
			other[row.Name] = 0
			continue
		}
		if c.PGMajor == t.PGMajor {
			same = append(same, row.Name)
		} else {
			other[row.Name] = c.PGMajor
		}
	}
	return same, other, nil
}

// getTemplateSync answers GET /api/v1/templates/{tname}/sync: every cluster
// of the template's major with its status and diff.
func (s *Server) getTemplateSync(w http.ResponseWriter, r *http.Request) {
	t, err := s.Store.GetTemplate(r.Context(), r.PathValue("tname"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	same, other, err := s.sameMajorClusters(r, *t)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	out := []SyncResult{}
	counts := map[string]int{SyncInSync: 0, SyncDiffers: 0, SyncBlocked: 0, SyncError: 0}
	for _, name := range same {
		res := s.templateSync(r.Context(), *t, name)
		counts[res.Status]++
		out = append(out, res)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"template": t.Name, "version": t.Version, "pg_major": t.PGMajor, "shared": t.Shared,
		"clusters": out, "counts": counts, "other_majors": other,
	})
}

// putTemplateShared answers PUT /api/v1/templates/{tname}/shared with
// {"shared": true|false}; a reason is required.
func (s *Server) putTemplateShared(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Shared *bool `json:"shared"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil || req.Shared == nil {
		writeErr(w, http.StatusBadRequest, errors.New(`the body must be {"shared": true|false}`))
		return
	}
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	name := r.PathValue("tname")
	if err := s.Store.SetTemplateShared(r.Context(), name, *req.Shared, actor(r), reason); err != nil {
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"name": name, "shared": *req.Shared})
}

// maxBulkPlan bounds one bulk plan.
const maxBulkPlan = 100

// templateBulkPlan answers POST /api/v1/templates/{tname}/plan with
// {"clusters": [...]} (empty: every cluster of the major that differs). It
// plans the template onto each cluster like POST /clusters/{name}/config/plan
// and changes nothing: there is no bulk apply.
func (s *Server) templateBulkPlan(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Clusters []string `json:"clusters"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("body: %w", err))
		return
	}
	t, err := s.Store.GetTemplate(r.Context(), r.PathValue("tname"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	same, other, err := s.sameMajorClusters(r, *t)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	targets := req.Clusters
	all := len(targets) == 0
	if all {
		targets = same
	}
	if len(targets) > maxBulkPlan {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("at most %d clusters in one plan", maxBulkPlan))
		return
	}
	seen := map[string]bool{}
	out := []map[string]any{}
	for _, name := range targets {
		if seen[name] {
			continue
		}
		seen[name] = true
		if m, ok := other[name]; ok {
			out = append(out, map[string]any{"cluster": name, "status": SyncError,
				"error": fmt.Sprintf("template %s is for PostgreSQL %d, the cluster runs %d", t.Name, t.PGMajor, m)})
			continue
		}
		if !sees(r, name) {
			out = append(out, map[string]any{"cluster": name, "status": SyncError, "error": store.ErrNotFound.Error()})
			continue
		}
		res := s.templateSync(r.Context(), *t, name)
		if all && res.Status == SyncInSync {
			continue
		}
		item := map[string]any{"cluster": name, "status": res.Status, "base_version": res.BaseVersion, "change_set": res.ChangeSet}
		if res.Error != "" {
			item["error"] = res.Error
		} else {
			// The same answer as config/plan, so the panel shows it alike.
			old, cur, _, err := s.configTarget(r.Context(), name, res.ChangeSet)
			if err != nil {
				item["status"], item["error"] = SyncError, err.Error()
			} else {
				item["plan"] = pgconfig.Diff(old, cur, s.Catalogs[cur.PGMajor])
				item["report"] = s.report(r.Context(), cur)
			}
		}
		out = append(out, item)
	}
	writeJSON(w, http.StatusOK, map[string]any{"template": t.Name, "version": t.Version, "plans": out,
		"note": "Plans only. Apply each cluster on its own with POST /api/v1/clusters/{name}/config/apply, the change_set, If-Match: base_version and a reason."})
}
