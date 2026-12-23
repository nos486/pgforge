package controller

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/ctlha"
	"github.com/nos486/pgforge/internal/dialer"
	"github.com/nos486/pgforge/internal/store"
	"github.com/nos486/pgforge/internal/totp"
)

// Panel access (plan §14): users with a role on every cluster and roles on
// single clusters (access.go), login sessions, API tokens, TOTP, and
// permissions enforced here for every API route.

// Permissions.
const (
	PermRead        = "read"         // every GET and read-only checks
	PermAudit       = "audit.read"   // the audit log
	PermOps         = "ops"          // restarts, switchover, backups, job control
	PermConfigEdit  = "config.edit"  // store new desired-state versions
	PermConfigApply = "config.apply" // roll versions out, change the database
	PermApprove     = "approve"      // second person of a four-eyes operation
	PermAdmin       = "admin"        // users, settings
	PermDataRead    = "data.read"    // see table rows, run read-only SQL
	PermDataWrite   = "data.write"   // edit rows, run SQL that changes data
	permSelf        = "self"         // any signed-in user, about themselves
)

// Roles maps each role to its permissions.
var Roles = map[string][]string{
	RoleNone:   {},
	"viewer":   {PermRead},
	"auditor":  {PermRead, PermAudit},
	"operator": {PermRead, PermOps},
	"dba":      {PermRead, PermOps, PermConfigEdit, PermConfigApply, PermApprove, PermDataRead, PermDataWrite},
	"admin":    {PermRead, PermAudit, PermOps, PermConfigEdit, PermConfigApply, PermApprove, PermAdmin, PermDataRead, PermDataWrite},
}

// routePerms are the permissions of routes that are not plain reads. A GET
// that is not listed needs PermRead; any other unlisted method needs
// PermAdmin, so a new write route is closed until it is classified here.
var routePerms = map[string]string{
	"GET /api/v1/audit":                                       PermAudit,
	"POST /api/v1/validate":                                   PermRead,
	"POST /api/v1/preview":                                    PermRead,
	"POST /api/v1/catalog/{major}/check":                      PermRead,
	"POST /api/v1/clusters/{name}/config/plan":                PermRead,
	"POST /api/v1/clusters/{name}/hba/simulate":               PermRead,
	"POST /api/v1/clusters/{name}/pitr/check":                 PermRead,
	"POST /api/v1/templates/{tname}/plan":                     PermRead,
	"POST /api/v1/clusters/{name}/timescale/lifetime/preview": PermRead,
	"POST /api/v1/gitops/plan":                                PermRead,

	"GET /api/v1/clusters/{name}/access":           PermAdmin,
	"PUT /api/v1/clusters/{name}/access/{user}":    PermAdmin,
	"DELETE /api/v1/clusters/{name}/access/{user}": PermAdmin,

	// Which clusters depend on this one, and the end of its management.
	"GET /api/v1/clusters/{name}/remove":           PermAdmin,
	"POST /api/v1/clusters/{name}/remove":          PermAdmin,
	"GET /api/v1/removed-clusters":                 PermAdmin,
	"POST /api/v1/removed-clusters/{id}/take-back": PermAdmin,

	// The first setup logs in to servers over SSH and creates a cluster.
	"POST /api/v1/setup/probe":   PermAdmin,
	"POST /api/v1/setup/propose": PermAdmin,
	"POST /api/v1/setup/install": PermAdmin,

	// Log lines can hold statements with their values.
	"GET /api/v1/clusters/{name}/logs":          PermOps,
	"PUT /api/v1/clusters/{name}/logs/settings": PermConfigEdit,

	"PUT /api/v1/clusters/{name}/alerts/settings":   PermConfigApply,
	"PUT /api/v1/clusters/{name}/entry":             PermConfigApply,
	"POST /api/v1/clusters/{name}/moves":            PermConfigApply,
	"POST /api/v1/clusters/{name}/moves/check":      PermConfigApply,
	"POST /api/v1/clusters/{name}/moves/{database}": PermConfigApply,
	"POST /api/v1/clusters/{name}/alerts/test":      PermOps,
	"POST /api/v1/clusters/{name}/silences":         PermOps,
	"DELETE /api/v1/clusters/{name}/silences/{id}":  PermOps,

	"POST /api/v1/clusters/{name}/secrets/{secret}/rotate": PermConfigApply,
	"POST /api/v1/clusters/{name}/certs/reissue":           PermConfigApply,
	"POST /api/v1/clusters/{name}/certs/rescue":            PermConfigApply,
	"PUT /api/v1/clusters/{name}/maintenance":              PermConfigApply,

	"POST /api/v1/bundles":                                   PermConfigEdit,
	"PUT /api/v1/bundles/{id}/data":                          PermConfigEdit,
	"POST /api/v1/bundles/{id}/verify":                       PermConfigEdit,
	"POST /api/v1/bundles/{id}/push":                         PermConfigEdit,
	"DELETE /api/v1/bundles/{id}":                            PermAdmin,
	"POST /api/v1/registry/images/trust":                     PermAdmin,
	"DELETE /api/v1/registry/images":                         PermAdmin,
	"POST /api/v1/registry/retention":                        PermAdmin,
	"POST /api/v1/registry/gc":                               PermAdmin,
	"PUT /api/v1/registry/consumers/{consumer}":              PermAdmin,
	"DELETE /api/v1/registry/consumers/{consumer}":           PermAdmin,
	"POST /api/v1/clusters/{name}/update":                    PermConfigApply,
	"POST /api/v1/clusters/{name}/update/extensions":         PermConfigApply,
	"POST /api/v1/clusters/{name}/restart":                   PermOps,
	"POST /api/v1/clusters/{name}/switchover":                PermOps,
	"POST /api/v1/clusters/{name}/planned-stop/check":        PermRead,
	"POST /api/v1/clusters/{name}/planned-stop":              PermOps,
	"DELETE /api/v1/clusters/{name}/planned-stop":            PermOps,
	"POST /api/v1/clusters/{name}/members/{member}/restart":  PermOps,
	"POST /api/v1/clusters/{name}/members/{member}/reinit":   PermOps,
	"POST /api/v1/clusters/{name}/members/{member}/move-wal": PermOps,
	"POST /api/v1/clusters/{name}/backups":                   PermOps,
	"POST /api/v1/clusters/{name}/logical":                   PermOps,
	"POST /api/v1/clusters/{name}/logical/{server}/cancel":   PermOps,
	"DELETE /api/v1/clusters/{name}/scheduled/{id}":          PermOps,
	"POST /api/v1/clusters/{name}/activity/{pid}/{action}":   PermOps,
	"DELETE /api/v1/clusters/{name}/wal/reserve":             PermOps,
	"POST /api/v1/clusters/{name}/queries/reset":             PermOps,
	"POST /api/v1/clusters/{name}/timescale/jobs/{id}":       PermOps,
	"POST /api/v1/clusters/{name}/restore-points":            PermOps,
	"POST /api/v1/clusters/{name}/pitr/side":                 PermOps,
	"DELETE /api/v1/clusters/{name}/pitr/side":               PermOps,
	"POST /api/v1/clusters/{name}/drills":                    PermOps,
	"POST /api/v1/clusters/{name}/drills/stop":               PermOps,

	"PUT /api/v1/clusters/{name}":                PermConfigEdit,
	"POST /api/v1/clusters/{name}/newer-version": PermConfigEdit,
	"PUT /api/v1/templates/{tname}":              PermConfigEdit,
	"DELETE /api/v1/templates/{tname}":           PermConfigEdit,
	"POST /api/v1/templates/import":              PermConfigEdit,
	"PUT /api/v1/templates/{tname}/shared":       PermConfigEdit,
	"POST /api/v1/gitops/poll":                   PermConfigEdit,

	"POST /api/v1/clusters/{name}/apply":                       PermConfigApply,
	"POST /api/v1/clusters/{name}/jobs/{job}/stop":             PermConfigApply,
	"POST /api/v1/clusters/{name}/config/apply":                PermConfigApply,
	"POST /api/v1/clusters/{name}/drift/resolve":               PermConfigApply,
	"POST /api/v1/clusters/{name}/objects/sync":                PermConfigApply,
	"POST /api/v1/clusters/{name}/objects/drop":                PermConfigApply,
	"POST /api/v1/clusters/{name}/extensions":                  PermConfigApply,
	"POST /api/v1/clusters/{name}/extensions/remove":           PermConfigApply,
	"POST /api/v1/extensions/images":                           PermConfigApply,
	"PUT /api/v1/extensions/sources":                           PermAdmin,
	"POST /api/v1/clusters/{name}/extensions/update":           PermConfigApply,
	"POST /api/v1/clusters/{name}/timescale/ops":               PermConfigApply,
	"POST /api/v1/clusters/{name}/timescale/lifetime":          PermConfigApply,
	"POST /api/v1/clusters/{name}/users/{user}/password":       PermConfigApply,
	"POST /api/v1/clusters/{name}/pitr/in-place":               PermConfigApply,
	"PUT /api/v1/clusters/{name}/backups/repo2/credentials":    PermConfigApply,
	"DELETE /api/v1/clusters/{name}/pitr/in-place/{id}":        PermConfigApply,
	"POST /api/v1/clusters/{name}/pitr/in-place/{id}/approve":  PermApprove,
	"POST /api/v1/clusters/{name}/pitr/in-place/{id}/continue": PermConfigApply,
	"POST /api/v1/clusters/{name}/nodes":                       PermConfigApply,
	"POST /api/v1/clusters/{name}/nodes/prepare":               PermAdmin,
	"DELETE /api/v1/clusters/{name}/nodes/{node}":              PermConfigApply,
	"POST /api/v1/clusters/{name}/nodes/{node}/replace":        PermConfigApply,
	"POST /api/v1/clusters/{name}/upgrade/rehearse":            PermConfigApply,
	"POST /api/v1/clusters/{name}/upgrade":                     PermConfigApply,
	"DELETE /api/v1/clusters/{name}/upgrade":                   PermConfigApply,
	"POST /api/v1/clusters/{name}/upgrade/continue":            PermConfigApply,
	"POST /api/v1/clusters/{name}/upgrade/undo":                PermConfigApply,
	"POST /api/v1/clusters/{name}/upgrade/finalize":            PermConfigApply,
	"POST /api/v1/clusters/{name}/upgrade/rollback":            PermConfigApply,
	"PUT /api/v1/clusters/{name}/replication":                  PermConfigApply,
	"PUT /api/v1/clusters/{name}/etcd":                         PermConfigApply,
	"POST /api/v1/clusters/{name}/dr/sync":                     PermConfigApply,
	"POST /api/v1/clusters/{name}/dr/promote":                  PermConfigApply,
	"POST /api/v1/clusters/{name}/dr/failback":                 PermConfigApply,
	"POST /api/v1/clusters/{name}/dr/replaced":                 PermConfigApply,
	"POST /api/v1/clusters/{name}/dr/drop-copy":                PermConfigApply,
	"POST /api/v1/clusters/{name}/dr/finish":                   PermConfigApply,
	"POST /api/v1/clusters/{name}/dr/rebuild":                  PermConfigApply,
	"POST /api/v1/clusters/{name}/dr/switchover":               PermConfigApply,
	"POST /api/v1/clusters/{name}/dr/drills":                   PermOps,
	"PUT /api/v1/clusters/{name}/migration/{source}":           PermConfigApply,
	"DELETE /api/v1/clusters/{name}/migration/{source}":        PermConfigApply,
	"POST /api/v1/clusters/{name}/migration/{source}/check":    PermConfigApply,
	"POST /api/v1/clusters/{name}/migration/{source}/trial":    PermConfigApply,

	// Backups of tables and databases.
	"POST /api/v1/clusters/{name}/logical/{server}/{id}/test":    PermOps,
	"POST /api/v1/clusters/{name}/logical/{server}/{id}/restore": PermConfigApply,
	"DELETE /api/v1/clusters/{name}/logical/{server}/{id}":       PermConfigApply,

	// Database browser: rows are more than a viewer may see.
	"GET /api/v1/clusters/{name}/browser/databases":               PermDataRead,
	"GET /api/v1/clusters/{name}/browser/tree":                    PermDataRead,
	"GET /api/v1/clusters/{name}/browser/table":                   PermDataRead,
	"GET /api/v1/clusters/{name}/browser/chunks":                  PermDataRead,
	"GET /api/v1/clusters/{name}/browser/access":                  PermDataRead,
	"PUT /api/v1/clusters/{name}/browser/access":                  PermConfigApply,
	"GET /api/v1/clusters/{name}/browser/report":                  PermDataRead,
	"POST /api/v1/clusters/{name}/browser/rows":                   PermDataRead,
	"POST /api/v1/clusters/{name}/browser/query":                  PermDataRead,
	"POST /api/v1/clusters/{name}/browser/execute":                PermDataWrite,
	"POST /api/v1/clusters/{name}/browser/edit":                   PermDataWrite,
	"POST /api/v1/clusters/{name}/browser/table":                  PermConfigApply,
	"POST /api/v1/clusters/{name}/browser/compression":            PermConfigApply,
	"POST /api/v1/clusters/{name}/browser/convert/plan":           PermConfigApply,
	"POST /api/v1/clusters/{name}/browser/convert":                PermConfigApply,
	"POST /api/v1/clusters/{name}/browser/jobs/{job}/stop":        PermConfigApply,
	"POST /api/v1/clusters/{name}/migration/{source}/copy":        PermConfigApply,
	"POST /api/v1/clusters/{name}/migration/{source}/copy/action": PermConfigApply,

	"GET /api/v1/me":                      permSelf,
	"POST /api/v1/logout":                 permSelf,
	"POST /api/v1/me/password":            permSelf,
	"POST /api/v1/me/totp":                permSelf,
	"POST /api/v1/me/totp/confirm":        permSelf,
	"GET /api/v1/me/sessions":             permSelf,
	"POST /api/v1/me/tokens":              permSelf,
	"DELETE /api/v1/me/sessions/{id}":     permSelf,
	"GET /api/v1/approvals":               permSelf,
	"GET /api/v1/approvals/{id}":          permSelf,
	"DELETE /api/v1/approvals/{id}":       permSelf,
	"POST /api/v1/approvals/{id}/approve": PermApprove,
	"POST /api/v1/approvals/{id}/reject":  PermApprove,

	"GET /api/v1/users":                     PermAdmin,
	"GET /api/v1/registry/consumers":        PermAdmin,
	"PUT /api/v1/users/{user}":              PermAdmin,
	"DELETE /api/v1/users/{user}":           PermAdmin,
	"POST /api/v1/users/{user}/reset-totp":  PermAdmin,
	"GET /api/v1/sessions":                  PermAdmin,
	"DELETE /api/v1/sessions/{id}":          PermAdmin,
	"GET /api/v1/settings/{setting}":        PermAdmin,
	"PUT /api/v1/settings/{setting}":        PermAdmin,
	"POST /api/v1/settings/ldap/test":       PermAdmin,
	"GET /api/v1/controller/backups":        PermAdmin,
	"POST /api/v1/controller/backups":       PermAdmin,
	"GET /api/v1/controller/backups/{file}": PermAdmin,
	"POST /api/v1/controller/recovery-key":  PermAdmin,
	"POST /api/v1/controller/restore":       PermAdmin,

	"GET /api/v1/controller/ha":                  PermAdmin,
	"POST /api/v1/controller/standbys":           PermAdmin,
	"DELETE /api/v1/controller/standbys/{sname}": PermAdmin,
	"POST /api/v1/controller/replica":            PermReplicate,
	"POST /api/v1/controller/demote":             PermReplicate,
}

// Session lifetimes.
const (
	SessionIdle     = 30 * time.Minute
	SessionLifetime = 12 * time.Hour
)

// Principal is the authenticated caller.
type Principal struct {
	User      string   `json:"user"`
	Role      string   `json:"role"`
	Kind      string   `json:"kind"` // bootstrap | session | token
	Perms     []string `json:"permissions"`
	SessionID string   `json:"session_id,omitempty"`
	// Grants are the permissions on single clusters; Perms hold on all.
	Grants map[string][]string `json:"-"`
}

// Can reports whether the principal has a permission on every cluster.
func (p *Principal) Can(perm string) bool { return perm == permSelf || slices.Contains(p.Perms, perm) }

type principalKey struct{}

func principalOf(r *http.Request) *Principal {
	p, _ := r.Context().Value(principalKey{}).(*Principal)
	return p
}

func withPrincipal(ctx context.Context, p *Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// actor is the name recorded in the audit log. The bootstrap token may act
// in someone's name with X-PGForge-Actor (break-glass, scripts and tests);
// signed-in users always act as themselves.
func actor(r *http.Request) string {
	p := principalOf(r)
	if p == nil {
		return "admin"
	}
	if p.Kind == "bootstrap" {
		if a := r.Header.Get("X-PGForge-Actor"); a != "" {
			return a
		}
	}
	return p.User
}

// permFor returns the permission a request needs.
func permFor(method, pattern string) string {
	if p, ok := routePerms[pattern]; ok {
		return p
	}
	if method == http.MethodGet || method == http.MethodHead {
		return PermRead
	}
	return PermAdmin
}

func (s *Server) bootstrapAllowed(ctx context.Context) bool {
	v, _ := s.Store.Setting(ctx, "bootstrap_token_disabled")
	return v != "true"
}

// authenticate resolves the bearer value of a request.
func (s *Server) authenticate(r *http.Request) (*Principal, error) {
	tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || tok == "" {
		return nil, errors.New("unauthorized")
	}
	if s.Token != "" && subtle.ConstantTimeCompare([]byte(tok), []byte(s.Token)) == 1 {
		if !s.bootstrapAllowed(r.Context()) {
			return nil, errors.New("the bootstrap token is disabled; sign in as a user")
		}
		return &Principal{User: "admin", Role: "admin", Kind: "bootstrap", Perms: Roles["admin"]}, nil
	}
	if strings.HasPrefix(tok, ctlha.TokenPrefix) {
		return s.standbyPrincipal(r.Context(), tok)
	}
	se, err := s.Store.LookupSession(r.Context(), tok, SessionIdle)
	if err != nil {
		return nil, errors.New("unauthorized")
	}
	u, err := s.Store.GetUser(r.Context(), se.User)
	if err != nil || u.Disabled {
		return nil, errors.New("unauthorized")
	}
	p := userPrincipal(u, se.Kind)
	p.SessionID = se.ID
	return p, nil
}

// auth authenticates every API call and checks the route's permission.
func (s *Server) auth(api *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/api/v1/login" {
			s.login(w, r)
			return
		}
		p, err := s.authenticate(r)
		if err != nil {
			writeErr(w, http.StatusUnauthorized, err)
			return
		}
		_, pattern := api.Handler(r)
		ctx := withPrincipal(r.Context(), p)
		if r.Method == http.MethodGet || permFor(r.Method, pattern) == PermRead {
			ctx = dialer.Read(ctx)
		}
		r = r.WithContext(ctx)
		setPathValues(r, pattern)
		if err := s.authorize(p, r, pattern); err != nil {
			writeAccessErr(w, err)
			return
		}
		if s.refuseWhenFenced(w, r, pattern) {
			return
		}
		if s.refuseOldVersion(w, r, pattern) {
			return
		}
		if s.holdForApproval(w, r, p, pattern) {
			return
		}
		api.ServeHTTP(w, r)
	})
}

// setPathValues fills r.PathValue for a pattern found with ServeMux.Handler,
// which (unlike routing) does not set them.
func setPathValues(r *http.Request, pattern string) {
	_, pp, ok := strings.Cut(pattern, " ")
	if !ok {
		return
	}
	ps, rs := strings.Split(pp, "/"), strings.Split(r.URL.Path, "/")
	if last := ps[len(ps)-1]; strings.HasSuffix(last, "...}") && len(rs) >= len(ps) {
		n := len(ps) - 1
		r.SetPathValue(strings.TrimSuffix(strings.TrimPrefix(last, "{"), "...}"), strings.Join(rs[n:], "/"))
		ps, rs = ps[:n], rs[:n]
	}
	if len(ps) != len(rs) {
		return
	}
	for i, seg := range ps {
		if strings.HasPrefix(seg, "{") && strings.HasSuffix(seg, "}") {
			r.SetPathValue(strings.Trim(seg, "{}"), rs[i])
		}
	}
}

var userName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._@-]{0,63}$`)

// login: {user, password, code?} -> a session bearer value. LDAP users are
// checked against the directory (ldap.go); TOTP is required once enabled.
func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	var req struct {
		User     string `json:"user"`
		Password string `json:"password"`
		Code     string `json:"code"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<12)).Decode(&req); err != nil || req.User == "" || req.Password == "" {
		writeErr(w, http.StatusBadRequest, errors.New("user and password are required"))
		return
	}
	ctx := r.Context()
	u, err := s.Store.CheckLogin(ctx, req.User, req.Password)
	if errors.Is(err, store.ErrBadLogin) {
		if lu, lerr := s.ldapLogin(ctx, req.User, req.Password); lerr == nil {
			u, err = lu, nil
		} else if errors.Is(lerr, store.ErrLocked) {
			err = lerr
		} else if !errors.Is(lerr, errLDAPOff) && !errors.Is(lerr, store.ErrBadLogin) {
			s.Log.Info("ldap login failed", "user", req.User, "err", lerr)
		}
	}
	if err != nil {
		code := http.StatusUnauthorized
		if errors.Is(err, store.ErrLocked) {
			code = http.StatusTooManyRequests
		}
		writeErr(w, code, err)
		return
	}
	secret, enabled, err := s.Store.TOTP(ctx, u.Name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if enabled {
		if req.Code == "" {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "enter the code from your authenticator app", "totp_required": true})
			return
		}
		step, ok := totp.Verify(secret, req.Code, time.Now())
		if !ok || !s.totpFresh(u.Name, step) {
			s.Store.LoginFailed(ctx, u.Name)
			writeErr(w, http.StatusUnauthorized, store.ErrBadLogin)
			return
		}
	}
	tok, exp, err := s.Store.NewSession(ctx, u.Name, "session", shortAgent(r.UserAgent())+" from "+clientIP(r), SessionLifetime)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	s.Store.LoginOK(ctx, u.Name)
	_ = s.Store.Audit(ctx, u.Name, "login", u.Name, "role "+u.Role)
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{"token": tok, "expires_at": exp, "user": u.Name, "role": u.Role,
		"totp_enabled": enabled, "idle_timeout_seconds": int(SessionIdle / time.Second)})
}

// shortAgent names the client of a session ("Firefox on Windows").
func shortAgent(ua string) string {
	browser := "client"
	for _, b := range []struct{ key, name string }{{"Edg/", "Edge"}, {"Firefox/", "Firefox"}, {"Chrome/", "Chrome"}, {"Safari/", "Safari"}, {"curl/", "curl"}, {"Go-http-client", "Go client"}} {
		if strings.Contains(ua, b.key) {
			browser = b.name
			break
		}
	}
	for _, o := range []struct{ key, name string }{{"Windows", "Windows"}, {"Mac OS X", "macOS"}, {"Android", "Android"}, {"iPhone", "iOS"}, {"Linux", "Linux"}} {
		if strings.Contains(ua, o.key) {
			return browser + " on " + o.name
		}
	}
	return browser
}

func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// totpFresh refuses a code whose step was already used by this user.
func (s *Server) totpFresh(user string, step uint64) bool {
	s.authMu.Lock()
	defer s.authMu.Unlock()
	if s.totpUsed == nil {
		s.totpUsed = map[string]uint64{}
	}
	if s.totpUsed[user] >= step {
		return false
	}
	s.totpUsed[user] = step
	return true
}

func (s *Server) logout(w http.ResponseWriter, r *http.Request) {
	tok, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if p := principalOf(r); p != nil && p.Kind != "bootstrap" {
		_ = s.Store.DeleteSession(r.Context(), p.User, tok)
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) me(w http.ResponseWriter, r *http.Request) {
	p := principalOf(r)
	out := map[string]any{"user": p.User, "role": p.Role, "kind": p.Kind, "permissions": p.Perms, "session_id": p.SessionID, "four_eyes": s.fourEyesActive(r.Context()),
		"clusters": map[string]any{}}
	if p.Kind != "bootstrap" {
		if u, err := s.Store.GetUser(r.Context(), p.User); err == nil {
			out["clusters"] = s.meClusters(r.Context(), p, u)
			out["totp_enabled"], out["source"] = u.TOTPEnabled, u.Source
		}
	}
	writeJSON(w, http.StatusOK, out)
}

func validPassword(pw string) error {
	if len(pw) < 12 {
		return errors.New("a password needs at least 12 characters")
	}
	return nil
}

// changeOwnPassword: {current, new}.
func (s *Server) changeOwnPassword(w http.ResponseWriter, r *http.Request) {
	p := principalOf(r)
	var req struct{ Current, New string }
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<12)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if _, err := s.Store.CheckLogin(r.Context(), p.User, req.Current); err != nil {
		writeErr(w, http.StatusForbidden, errors.New("the current password is wrong (or the account is not local)"))
		return
	}
	if err := validPassword(req.New); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	tok, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if err := s.Store.ChangePassword(r.Context(), p.User, req.New, tok); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// startTOTP creates a pending secret and returns it once.
func (s *Server) startTOTP(w http.ResponseWriter, r *http.Request) {
	p := principalOf(r)
	if p.Kind == "bootstrap" {
		writeErr(w, http.StatusBadRequest, errors.New("the bootstrap token has no user to enroll"))
		return
	}
	if _, on, _ := s.Store.TOTP(r.Context(), p.User); on {
		writeErr(w, http.StatusConflict, errors.New("TOTP is already on; an admin can reset it"))
		return
	}
	sec, err := totp.NewSecret()
	if err == nil {
		err = s.Store.SetTOTP(r.Context(), p.User, sec, false, p.User)
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]string{"secret": totp.Base32(sec), "uri": totp.URI("PGForge", p.User, sec)})
}

// confirmTOTP turns TOTP on once the user proves the app has the secret.
func (s *Server) confirmTOTP(w http.ResponseWriter, r *http.Request) {
	p := principalOf(r)
	var req struct{ Code string }
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<12)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	sec, on, err := s.Store.TOTP(r.Context(), p.User)
	if err != nil || sec == nil || on {
		writeErr(w, http.StatusConflict, errors.New("start the enrollment first"))
		return
	}
	step, ok := totp.Verify(sec, req.Code, time.Now())
	if !ok || !s.totpFresh(p.User, step) {
		writeErr(w, http.StatusBadRequest, errors.New("the code does not match; check the phone's clock"))
		return
	}
	if err := s.Store.EnableTOTP(r.Context(), p.User); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) mySessions(w http.ResponseWriter, r *http.Request) {
	l, err := s.Store.Sessions(r.Context(), principalOf(r).User)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, l)
}

// newToken: {name, days} -> an API token acting as the caller, shown once.
func (s *Server) newToken(w http.ResponseWriter, r *http.Request) {
	p := principalOf(r)
	var req struct {
		Name string `json:"name"`
		Days int    `json:"days"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<12)).Decode(&req); err != nil || req.Name == "" {
		writeErr(w, http.StatusBadRequest, errors.New("a token name is required"))
		return
	}
	if p.Kind == "bootstrap" {
		writeErr(w, http.StatusBadRequest, errors.New("sign in as a user to create tokens"))
		return
	}
	if req.Days <= 0 || req.Days > 365 {
		req.Days = 90
	}
	tok, exp, err := s.Store.NewSession(r.Context(), p.User, "token", req.Name, time.Duration(req.Days)*24*time.Hour)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	_ = s.Store.Audit(r.Context(), p.User, "token.create", p.User, req.Name)
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{"token": tok, "expires_at": exp, "note": "shown once"})
}

func (s *Server) deleteMySession(w http.ResponseWriter, r *http.Request) {
	p := principalOf(r)
	if err := s.Store.DeleteSession(r.Context(), p.User, r.PathValue("id")); err != nil {
		writeStoreErr(w, err)
		return
	}
	_ = s.Store.Audit(r.Context(), p.User, "session.revoke", p.User, r.PathValue("id"))
	w.WriteHeader(http.StatusNoContent)
}

// --- administration ---

func (s *Server) listUsers(w http.ResponseWriter, r *http.Request) {
	l, err := s.Store.Users(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, l)
}

// putUser: {role, password?, disabled?, clusters?}. role holds on every
// cluster ("none" for a user of single clusters); clusters maps cluster
// names to roles and replaces the user's list when it is given.
func (s *Server) putUser(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("user")
	var req struct {
		Role     string `json:"role"`
		Password string `json:"password"`
		Disabled bool   `json:"disabled"`

		Clusters map[string]string `json:"clusters"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<18)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if !userName.MatchString(name) || name == "admin" {
		writeErr(w, http.StatusBadRequest, errors.New("user names are letters, digits, '.', '_', '@' or '-'; 'admin' is the bootstrap token"))
		return
	}
	if _, ok := Roles[req.Role]; !ok {
		writeErr(w, http.StatusBadRequest, errors.New("role must be none, viewer, auditor, operator, dba or admin"))
		return
	}
	if req.Password != "" {
		if err := validPassword(req.Password); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
	}
	src := "local"
	var had map[string]string
	if old, err := s.Store.GetUser(r.Context(), name); err == nil {
		src, had = old.Source, old.Clusters
	}
	if err := s.checkClusterRoles(r.Context(), req.Clusters, had); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if err := s.Store.PutUser(r.Context(), store.User{Name: name, Role: req.Role, Disabled: req.Disabled, Source: src, Clusters: req.Clusters}, req.Password, actor(r)); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	u, _ := s.Store.GetUser(r.Context(), name)
	writeJSON(w, http.StatusOK, u)
}

func (s *Server) deleteUser(w http.ResponseWriter, r *http.Request) {
	if r.PathValue("user") == principalOf(r).User {
		writeErr(w, http.StatusBadRequest, errors.New("you cannot delete yourself"))
		return
	}
	if err := s.Store.DeleteUser(r.Context(), r.PathValue("user"), actor(r)); err != nil {
		writeStoreErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) resetTOTP(w http.ResponseWriter, r *http.Request) {
	if err := s.Store.SetTOTP(r.Context(), r.PathValue("user"), nil, false, actor(r)); err != nil {
		writeStoreErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) allSessions(w http.ResponseWriter, r *http.Request) {
	l, err := s.Store.Sessions(r.Context(), "")
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, l)
}

func (s *Server) deleteAnySession(w http.ResponseWriter, r *http.Request) {
	if err := s.Store.DeleteSession(r.Context(), "", r.PathValue("id")); err != nil {
		writeStoreErr(w, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "session.revoke", "", r.PathValue("id"))
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) registerAuthRoutes(api *http.ServeMux) {
	api.HandleFunc("GET /api/v1/me", s.me)
	api.HandleFunc("POST /api/v1/logout", s.logout)
	api.HandleFunc("POST /api/v1/me/password", s.changeOwnPassword)
	api.HandleFunc("POST /api/v1/me/totp", s.startTOTP)
	api.HandleFunc("POST /api/v1/me/totp/confirm", s.confirmTOTP)
	api.HandleFunc("GET /api/v1/me/sessions", s.mySessions)
	api.HandleFunc("POST /api/v1/me/tokens", s.newToken)
	api.HandleFunc("DELETE /api/v1/me/sessions/{id}", s.deleteMySession)
	api.HandleFunc("GET /api/v1/users", s.listUsers)
	api.HandleFunc("PUT /api/v1/users/{user}", s.putUser)
	api.HandleFunc("DELETE /api/v1/users/{user}", s.deleteUser)
	api.HandleFunc("POST /api/v1/users/{user}/reset-totp", s.resetTOTP)
	api.HandleFunc("GET /api/v1/clusters/{name}/access", s.listAccess)
	api.HandleFunc("PUT /api/v1/clusters/{name}/access/{user}", s.putAccess)
	api.HandleFunc("DELETE /api/v1/clusters/{name}/access/{user}", s.deleteAccess)
	api.HandleFunc("GET /api/v1/sessions", s.allSessions)
	api.HandleFunc("DELETE /api/v1/sessions/{id}", s.deleteAnySession)
	api.HandleFunc("GET /api/v1/settings/{setting}", s.getSetting)
	api.HandleFunc("PUT /api/v1/settings/{setting}", s.putSetting)
	api.HandleFunc("POST /api/v1/settings/ldap/test", s.testLDAP)
	api.HandleFunc("GET /api/v1/approvals", s.listApprovals)
	api.HandleFunc("GET /api/v1/approvals/{id}", s.getApproval)
	api.HandleFunc("DELETE /api/v1/approvals/{id}", s.cancelApproval)
	api.HandleFunc("POST /api/v1/approvals/{id}/approve", s.approve)
	api.HandleFunc("POST /api/v1/approvals/{id}/reject", s.reject)
}
