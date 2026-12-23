package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/netip"
	"slices"
	"sort"
	"strings"

	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// Access per cluster (plan §14). A user's role holds on every cluster; a
// role on single clusters adds to it there. RoleNone gives nothing by
// itself, for users who only see the clusters they were given.
//
// Every route has a scope. Routes under /clusters/{name} are checked against
// that cluster; the others are listed in routeScopes. A route that is not
// listed needs its permission on every cluster, so a new one is closed to
// users of single clusters until someone decides what they may see.

// RoleNone is the role of a user without access to clusters in general.
const RoleNone = "none"

type routeScope int

const (
	// scopeAll needs the permission on every cluster (shared things:
	// users, settings, the registry, templates, the controller).
	scopeAll routeScope = iota
	// scopeCluster needs it on the cluster in the path.
	scopeCluster
	// scopeAny needs it on some cluster and answers nothing about clusters.
	scopeAny
	// scopeFiltered needs it on some cluster; the handler leaves out what
	// belongs to clusters the caller may not see.
	scopeFiltered
	// scopeSelf is open to every signed-in user, about themselves.
	scopeSelf
)

func (s routeScope) String() string {
	return [...]string{"all-clusters", "cluster", "any-cluster", "filtered", "self"}[s]
}

// clusterPrefix starts the path of every route about one cluster.
const clusterPrefix = "/api/v1/clusters/{name}"

// routeScopes are the scopes of the routes outside /clusters/{name}.
var routeScopes = map[string]routeScope{
	"GET /api/v1/compat":                 scopeAny,
	"POST /api/v1/validate":              scopeAny,
	"POST /api/v1/preview":               scopeAny,
	"GET /api/v1/tune":                   scopeAny,
	"GET /api/v1/catalog/{major}":        scopeAny,
	"POST /api/v1/catalog/{major}/check": scopeAny,
	"GET /api/v1/openapi.json":           scopeAny,

	"GET /api/v1/clusters":                scopeFiltered,
	"GET /api/v1/write-load":              scopeFiltered,
	"GET /api/v1/overview":                scopeFiltered,
	"GET /api/v1/alerts":                  scopeFiltered,
	"GET /api/v1/jobs/{id}":               scopeFiltered,
	"GET /api/v1/audit":                   scopeFiltered,
	"POST /api/v1/gitops/plan":            scopeFiltered,
	"GET /api/v1/gitops":                  scopeFiltered,
	"GET /api/v1/registry/images":         scopeFiltered,
	"GET /api/v1/templates/{tname}/sync":  scopeFiltered,
	"POST /api/v1/templates/{tname}/plan": scopeFiltered,
	"GET /api/v1/approvals":               scopeFiltered,
	"GET /api/v1/approvals/{id}":          scopeFiltered,
	"DELETE /api/v1/approvals/{id}":       scopeFiltered,
	"POST /api/v1/approvals/{id}/approve": scopeFiltered,
	"POST /api/v1/approvals/{id}/reject":  scopeFiltered,

	// Shared, and needed to work on a single cluster: the images an update
	// can use, and the parameter sets a change can start from.
	"GET /api/v1/bundles":                  scopeAny,
	"GET /api/v1/bundles/{id}":             scopeAny,
	"GET /api/v1/templates":                scopeAny,
	"GET /api/v1/templates/{tname}":        scopeAny,
	"GET /api/v1/templates/{tname}/export": scopeAny,

	"GET /api/v1/me":                  scopeSelf,
	"POST /api/v1/logout":             scopeSelf,
	"POST /api/v1/me/password":        scopeSelf,
	"POST /api/v1/me/totp":            scopeSelf,
	"POST /api/v1/me/totp/confirm":    scopeSelf,
	"GET /api/v1/me/sessions":         scopeSelf,
	"POST /api/v1/me/tokens":          scopeSelf,
	"DELETE /api/v1/me/sessions/{id}": scopeSelf,

	"GET /api/v1/removed-clusters":                 scopeAll,
	"POST /api/v1/removed-clusters/{id}/take-back": scopeAll,
	"GET /api/v1/audit/export":                     scopeAll,
	"POST /api/v1/setup/probe":                     scopeAll,
	"POST /api/v1/setup/propose":                   scopeAll,
	"POST /api/v1/setup/install":                   scopeAll,
	"POST /api/v1/bundles":                         scopeAll,
	"PUT /api/v1/bundles/{id}/data":                scopeAll,
	"POST /api/v1/bundles/{id}/verify":             scopeAll,
	"POST /api/v1/bundles/{id}/push":               scopeAll,
	"DELETE /api/v1/bundles/{id}":                  scopeAll,
	"POST /api/v1/extensions/images":               scopeAll,
	"GET /api/v1/extensions/sources":               scopeAll,
	"PUT /api/v1/extensions/sources":               scopeAll,
	"POST /api/v1/registry/images/trust":           scopeAll,
	"DELETE /api/v1/registry/images":               scopeAll,
	"POST /api/v1/registry/retention":              scopeAll,
	"POST /api/v1/registry/gc":                     scopeAll,
	"GET /api/v1/registry/consumers":               scopeAll,
	"PUT /api/v1/registry/consumers/{consumer}":    scopeAll,
	"DELETE /api/v1/registry/consumers/{consumer}": scopeAll,
	"POST /api/v1/templates/import":                scopeAll,
	"PUT /api/v1/templates/{tname}":                scopeAll,
	"DELETE /api/v1/templates/{tname}":             scopeAll,
	"PUT /api/v1/templates/{tname}/shared":         scopeAll,
	"POST /api/v1/gitops/poll":                     scopeAll,
	"GET /api/v1/users":                            scopeAll,
	"PUT /api/v1/users/{user}":                     scopeAll,
	"DELETE /api/v1/users/{user}":                  scopeAll,
	"POST /api/v1/users/{user}/reset-totp":         scopeAll,
	"GET /api/v1/sessions":                         scopeAll,
	"DELETE /api/v1/sessions/{id}":                 scopeAll,
	"GET /api/v1/settings/{setting}":               scopeAll,
	"PUT /api/v1/settings/{setting}":               scopeAll,
	"POST /api/v1/settings/ldap/test":              scopeAll,
	"GET /api/v1/controller/backups":               scopeAll,
	"POST /api/v1/controller/backups":              scopeAll,
	"GET /api/v1/controller/backups/{file}":        scopeAll,
	"POST /api/v1/controller/recovery-key":         scopeAll,
	"POST /api/v1/controller/restore":              scopeAll,
	"GET /api/v1/controller/ha":                    scopeAll,
	"POST /api/v1/controller/standbys":             scopeAll,
	"DELETE /api/v1/controller/standbys/{sname}":   scopeAll,
	"POST /api/v1/controller/replica":              scopeAll,
	"POST /api/v1/controller/demote":               scopeAll,
}

// scopeOf returns the scope of a route.
func scopeOf(pattern string) routeScope {
	_, path, _ := strings.Cut(pattern, " ")
	if path == clusterPrefix || strings.HasPrefix(path, clusterPrefix+"/") {
		return scopeCluster
	}
	return routeScopes[pattern] // scopeAll when it is not listed
}

// CanOn reports whether the principal has a permission on one cluster.
func (p *Principal) CanOn(perm, cluster string) bool {
	return p.Can(perm) || slices.Contains(p.Grants[cluster], perm)
}

// CanAny reports whether the principal has a permission on some cluster.
func (p *Principal) CanAny(perm string) bool {
	if p.Can(perm) {
		return true
	}
	for _, perms := range p.Grants {
		if slices.Contains(perms, perm) {
			return true
		}
	}
	return false
}

// CanAll reports whether it has a permission on every one of the clusters;
// with none, it needs the permission in general.
func (p *Principal) CanAll(perm string, clusters []string) bool {
	if p.Can(perm) {
		return true
	}
	for _, c := range clusters {
		if !p.CanOn(perm, c) {
			return false
		}
	}
	return len(clusters) > 0
}

// clustersWith lists the clusters a permission holds on; nil means all.
func (p *Principal) clustersWith(perm string) []string {
	if p == nil || p.Can(perm) {
		return nil
	}
	out := []string{}
	for c, perms := range p.Grants {
		if slices.Contains(perms, perm) {
			out = append(out, c)
		}
	}
	sort.Strings(out)
	return out
}

// sees reports whether the caller of r may read a cluster.
func sees(r *http.Request, cluster string) bool {
	p := principalOf(r)
	return p == nil || p.CanOn(PermRead, cluster)
}

// visibleClusters are the stored clusters the caller of r may read.
func (s *Server) visibleClusters(r *http.Request) ([]store.ClusterRow, error) {
	l, err := s.Store.ListClusters(r.Context())
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(l, func(c store.ClusterRow) bool { return !sees(r, c.Name) }), nil
}

// userPrincipal is the principal of a stored user.
func userPrincipal(u *store.User, kind string) *Principal {
	p := &Principal{User: u.Name, Role: u.Role, Kind: kind, Perms: Roles[u.Role], Grants: map[string][]string{}}
	for _, m := range []map[string]string{u.Clusters, u.LDAPClusters} {
		for c, role := range m {
			for _, perm := range Roles[role] {
				if !slices.Contains(p.Grants[c], perm) {
					p.Grants[c] = append(p.Grants[c], perm)
				}
			}
		}
	}
	return p
}

// errAccess is a refused request with its status.
type errAccess struct {
	code int
	msg  string
}

func (e errAccess) Error() string { return e.msg }

func writeAccessErr(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	var a errAccess
	if errors.As(err, &a) {
		code = a.code
	}
	writeErr(w, code, err)
}

// authorize checks a request (with its path values set) against the scope
// and permission of its route. A cluster the caller may not read answers
// like one that does not exist.
func (s *Server) authorize(p *Principal, r *http.Request, pattern string) error {
	perm := permFor(r.Method, pattern)
	forbidden := errAccess{http.StatusForbidden, "your role (" + p.Role + ") lacks the " + perm + " permission"}
	if pattern == "" { // no such route; the mux answers 404 or 405
		if p.CanAny(perm) || p.CanAny(PermRead) {
			return nil
		}
		return forbidden
	}
	switch scopeOf(pattern) {
	case scopeSelf:
		return nil
	case scopeAny, scopeFiltered:
		if !p.CanAny(perm) {
			return forbidden
		}
		return nil
	case scopeCluster:
		if p.Can(perm) {
			return nil
		}
		if !p.CanAny(PermRead) { // no cluster at all, such as the token of a standby controller
			return forbidden
		}
		name := r.PathValue("name")
		notFound := errAccess{http.StatusNotFound, store.ErrNotFound.Error()}
		if name == "" || !p.CanOn(PermRead, name) {
			return notFound
		}
		if _, listed := routePerms[pattern]; !listed && perm == PermAdmin {
			return forbidden // an unclassified write route
		}
		if !p.CanOn(perm, name) {
			return errAccess{http.StatusForbidden, "your access to " + name + " lacks the " + perm + " permission"}
		}
		// Only a role on every cluster creates one.
		if _, err := s.Store.GetCluster(r.Context(), name); err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return notFound
			}
			return err
		}
		peers, err := s.peerClusters(r, pattern)
		if err != nil {
			return err
		}
		for _, c := range peers {
			if !p.CanOn(perm, c) {
				return errAccess{http.StatusForbidden, "this also acts on cluster " + c + ", where you lack the " + perm + " permission"}
			}
		}
		return nil
	}
	if !p.Can(perm) {
		if p.CanAny(perm) {
			return errAccess{http.StatusForbidden, "this is shared by all clusters and needs the " + perm + " permission on all of them"}
		}
		return forbidden
	}
	return nil
}

// peerClusters lists the other clusters a request acts on: a DR operation
// works on both sites. It leaves the body readable.
func (s *Server) peerClusters(r *http.Request, pattern string) ([]string, error) {
	if r.Method == http.MethodGet || r.Method == http.MethodHead || !strings.HasPrefix(pattern, r.Method+" "+clusterPrefix+"/dr/") {
		return nil, nil
	}
	var out []string
	add := func(c string) {
		if c != "" && c != r.PathValue("name") && !slices.Contains(out, c) {
			out = append(out, c)
		}
	}
	c, _, err := s.loadDRSpec(r.Context(), r.PathValue("name"))
	if err != nil {
		return nil, err
	}
	if c.DR.StandbyOf != nil {
		add(c.DR.StandbyOf.Cluster)
	}
	if r.Body != nil {
		b, err := io.ReadAll(io.LimitReader(r.Body, 1<<20+1))
		if err != nil || len(b) > 1<<20 {
			return nil, errAccess{http.StatusRequestEntityTooLarge, "request body too large"}
		}
		r.Body = io.NopCloser(bytes.NewReader(b))
		var body drConfirmBody
		_ = json.NewDecoder(bytes.NewReader(b)).Decode(&body) // the handler reports a bad body
		add(body.Primary)
	}
	return out, nil
}

// checkSpecAccess refuses a new version that reaches into clusters the
// caller may not change: PGForge would install on a server that belongs to
// one, or copy its secrets to a new DR site. prev is the version before.
func (s *Server) checkSpecAccess(ctx context.Context, p *Principal, prev, next *spec.Cluster) error {
	if p == nil || p.Can(PermConfigEdit) {
		return nil
	}
	if so := next.DR.StandbyOf; so != nil && (prev == nil || prev.DR.StandbyOf == nil || prev.DR.StandbyOf.Cluster != so.Cluster) && !p.CanOn(PermConfigEdit, so.Cluster) {
		return errAccess{http.StatusForbidden, "dr.standby_of names a cluster you may not change"}
	}
	fresh := specAddrs(next)
	if prev != nil {
		for a := range specAddrs(prev) {
			delete(fresh, a)
		}
	}
	if len(fresh) == 0 {
		return nil
	}
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return err
	}
	for _, row := range rows {
		if row.Name == next.Name || p.CanOn(PermConfigEdit, row.Name) {
			continue
		}
		o, err := s.loadSpec(ctx, row.Name)
		if err != nil {
			return fmt.Errorf("could not check the server addresses against the other clusters: %w", err)
		}
		for a := range specAddrs(o) {
			if fresh[a] {
				return errAccess{http.StatusForbidden, "the address " + a + " is used by a cluster you may not change; ask an administrator of all clusters"}
			}
		}
	}
	return nil
}

// specAddrs are the addresses of a cluster's servers and its VIP.
func specAddrs(c *spec.Cluster) map[string]bool {
	out := map[string]bool{}
	add := func(v string) {
		if a, err := netip.ParseAddr(v); err == nil {
			v = a.Unmap().String()
		}
		if v != "" {
			out[v] = true
		}
	}
	for _, sv := range c.Servers {
		add(sv.IP)
	}
	add(c.Network.VIP)
	return out
}

// approvalClusters lists the clusters a held request acts on; none means it
// is about something shared.
func (s *Server) approvalClusters(ctx context.Context, a *store.Approval) ([]string, error) {
	req, pattern, err := s.heldRequest(ctx, a)
	if err != nil || scopeOf(pattern) != scopeCluster || req.PathValue("name") == "" {
		return nil, err
	}
	peers, err := s.peerClusters(req, pattern)
	return append([]string{req.PathValue("name")}, peers...), err
}

// heldRequest rebuilds the request of an approval.
func (s *Server) heldRequest(ctx context.Context, a *store.Approval) (*http.Request, string, error) {
	req, err := http.NewRequestWithContext(ctx, a.Method, a.Path, bytes.NewReader(a.Body))
	if err != nil {
		return nil, "", err
	}
	_, pattern := s.api.Handler(req)
	setPathValues(req, pattern)
	return req, pattern, nil
}

// seesApproval reports whether the caller may see a held request: the
// requester, and whoever may read every cluster it acts on.
func (s *Server) seesApproval(r *http.Request, a *store.Approval) bool {
	p := principalOf(r)
	if p.Can(PermRead) || a.Requester == actor(r) {
		return true
	}
	cl, err := s.approvalClusters(r.Context(), a)
	return err == nil && p.CanAll(PermRead, cl)
}

// visibleApproval loads the approval of the path, or answers 404.
func (s *Server) visibleApproval(w http.ResponseWriter, r *http.Request) (*store.Approval, bool) {
	a, err := s.Store.GetApproval(r.Context(), r.PathValue("id"))
	if err == nil && !s.seesApproval(r, a) {
		err = store.ErrNotFound
	}
	if err != nil {
		writeStoreErr(w, err)
		return nil, false
	}
	return a, true
}

// mayDecide checks the approve permission on every cluster a request acts on.
func (s *Server) mayDecide(r *http.Request, a *store.Approval) error {
	p := principalOf(r)
	if p.Can(PermApprove) {
		return nil
	}
	cl, err := s.approvalClusters(r.Context(), a)
	if err != nil {
		return err
	}
	if !p.CanAll(PermApprove, cl) {
		return errors.New("you lack the approve permission for this request")
	}
	return nil
}

// limitGitOps removes what a plan says about clusters the caller may not
// read. Files the caller sent stay listed (sent), without a comparison.
func limitGitOps(r *http.Request, in GitOpsPlan, sent bool) GitOpsPlan {
	if p := principalOf(r); p == nil || p.Can(PermRead) {
		return in
	}
	out := GitOpsPlan{Source: in.Source, Clusters: []ClusterPlan{}}
	for _, c := range in.Clusters {
		if c.Cluster == "" && sent || c.Cluster != "" && sees(r, c.Cluster) {
			out.Clusters = append(out.Clusters, c)
		} else if sent {
			out.Clusters = append(out.Clusters, ClusterPlan{File: c.File, Cluster: c.Cluster, Status: GitOpsInvalid,
				Error: "no such cluster, or you have no access to it; only a user of all clusters creates one"})
		}
	}
	for _, n := range in.NotInGit {
		if sees(r, n) {
			out.NotInGit = append(out.NotInGit, n)
		}
	}
	out.count()
	return out
}

// --- roles on one cluster ---

// ClusterAccess is one user's access to a cluster.
type ClusterAccess struct {
	User     string `json:"user"`
	Role     string `json:"role,omitempty"`      // the role given on this cluster
	LDAPRole string `json:"ldap_role,omitempty"` // the role from directory groups
	AllRole  string `json:"all_role,omitempty"`  // the role on every cluster
	Disabled bool   `json:"disabled,omitempty"`
}

// listAccess: GET /clusters/{name}/access, everyone who can reach the cluster.
func (s *Server) listAccess(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if _, err := s.Store.GetCluster(r.Context(), name); err != nil {
		writeStoreErr(w, err)
		return
	}
	users, err := s.Store.Users(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	out := []ClusterAccess{}
	for _, u := range users {
		a := ClusterAccess{User: u.Name, Role: u.Clusters[name], LDAPRole: u.LDAPClusters[name], Disabled: u.Disabled}
		if u.Role != RoleNone {
			a.AllRole = u.Role
		}
		if a.Role != "" || a.LDAPRole != "" || a.AllRole != "" {
			out = append(out, a)
		}
	}
	writeJSON(w, http.StatusOK, out)
}

// putAccess: PUT /clusters/{name}/access/{user} {role}. An admin of the
// cluster gives an existing user a role on it; the role on every cluster and
// the roles on other clusters stay as they are.
func (s *Server) putAccess(w http.ResponseWriter, r *http.Request) {
	name, user := r.PathValue("name"), r.PathValue("user")
	var req struct {
		Role string `json:"role"`
	}
	if err := decodeBody(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if err := s.checkClusterRoles(r.Context(), map[string]string{name: req.Role}, nil); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if err := s.Store.SetClusterRole(r.Context(), user, name, req.Role, actor(r)); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			err = fmt.Errorf("no panel user %q: %w", user, err)
		}
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ClusterAccess{User: user, Role: req.Role})
}

func (s *Server) deleteAccess(w http.ResponseWriter, r *http.Request) {
	if err := s.Store.SetClusterRole(r.Context(), r.PathValue("user"), r.PathValue("name"), "", actor(r)); err != nil {
		writeStoreErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// checkClusterRoles validates cluster -> role. A cluster must exist unless
// it is already in old, so that an edit does not trip over a past one.
func (s *Server) checkClusterRoles(ctx context.Context, m, old map[string]string) error {
	for _, c := range slices.Sorted(maps.Keys(m)) {
		if _, ok := Roles[m[c]]; !ok || m[c] == RoleNone {
			return fmt.Errorf("%s: role must be viewer, auditor, operator, dba or admin", c)
		}
		if _, had := old[c]; had {
			continue
		}
		if _, err := s.Store.GetCluster(ctx, c); err != nil {
			return fmt.Errorf("cluster %q: %w", c, err)
		}
	}
	return nil
}

// meClusters is the caller's access to single clusters, for the panel.
func (s *Server) meClusters(ctx context.Context, p *Principal, u *store.User) map[string]any {
	out := map[string]any{}
	for c := range p.Grants {
		perms := []string{}
		for _, perm := range Roles["admin"] {
			if p.CanOn(perm, c) {
				perms = append(perms, perm)
			}
		}
		roles := []string{}
		for _, m := range []map[string]string{u.Clusters, u.LDAPClusters} {
			if role := m[c]; role != "" && !slices.Contains(roles, role) {
				roles = append(roles, role)
			}
		}
		out[c] = map[string]any{"role": strings.Join(roles, "+"), "permissions": perms, "four_eyes": s.fourEyesActive(ctx, c)}
	}
	return out
}
