package controller

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/go-ldap/ldap/v3"

	"github.com/nos486/pgforge/internal/store"
)

// LDAP / Active Directory sign-in (plan §14). The directory checks the
// password; group membership decides the role and the cluster roles on every login, so removing
// someone from a group takes effect at their next sign-in (and an admin
// can revoke their sessions at once).

// LDAPConfig is stored in the "ldap" setting. The bind password is kept
// encrypted on its own and never returned.
type LDAPConfig struct {
	Enabled            bool              `json:"enabled"`
	URL                string            `json:"url"`       // ldaps://dc1.example.com:636 or ldap://...
	StartTLS           bool              `json:"start_tls"` // for ldap:// URLs
	InsecureSkipVerify bool              `json:"insecure_skip_verify,omitempty"`
	CAPEM              string            `json:"ca_pem,omitempty"`
	BindDN             string            `json:"bind_dn"`
	BindPassword       string            `json:"bind_password,omitempty"` // write-only
	HasBindPassword    bool              `json:"has_bind_password"`
	BaseDN             string            `json:"base_dn"`
	UserFilter         string            `json:"user_filter"`     // %s is the escaped user name
	GroupAttribute     string            `json:"group_attribute"` // default memberOf
	RoleGroups         map[string]string `json:"role_groups"`     // role -> group DN
	// ClusterGroups give a role on one cluster to the members of a group.
	ClusterGroups  []LDAPClusterGroup `json:"cluster_groups,omitempty"`
	DefaultRole    string             `json:"default_role,omitempty"`
	TimeoutSeconds int                `json:"timeout_seconds,omitempty"`
}

// LDAPClusterGroup maps a directory group to a role on one cluster.
type LDAPClusterGroup struct {
	Group   string `json:"group"`
	Cluster string `json:"cluster"`
	Role    string `json:"role"`
}

// ldapAccess is what a user's groups give: the role on every cluster
// (RoleNone without one) and the roles on single clusters.
type ldapAccess struct {
	Role     string
	Clusters map[string]string
	DN       string
}

// errLDAPOff means LDAP sign-in is not configured.
var errLDAPOff = errors.New("ldap sign-in is off")

// roleOrder decides which role wins when a user is in several groups.
var roleOrder = []string{"admin", "dba", "operator", "auditor", "viewer"}

func (s *Server) ldapConfig(ctx context.Context) (*LDAPConfig, error) {
	v, err := s.Store.Setting(ctx, "ldap")
	if err != nil {
		return nil, err
	}
	c := &LDAPConfig{}
	if v != "" {
		if err := json.Unmarshal([]byte(v), c); err != nil {
			return nil, fmt.Errorf("ldap setting: %w", err)
		}
	}
	pw, err := s.Store.SealedSetting(ctx, "ldap_bind_password")
	if err != nil {
		return nil, err
	}
	c.BindPassword, c.HasBindPassword = pw, pw != ""
	if c.GroupAttribute == "" {
		c.GroupAttribute = "memberOf"
	}
	if c.UserFilter == "" {
		c.UserFilter = "(&(objectClass=person)(uid=%s))"
	}
	if c.TimeoutSeconds <= 0 {
		c.TimeoutSeconds = 10
	}
	return c, nil
}

func (c *LDAPConfig) validate() error {
	if !c.Enabled {
		return nil
	}
	if !strings.HasPrefix(c.URL, "ldaps://") && !strings.HasPrefix(c.URL, "ldap://") {
		return errors.New("url must start with ldaps:// or ldap://")
	}
	if strings.HasPrefix(c.URL, "ldap://") && !c.StartTLS {
		return errors.New("plain ldap:// sends passwords in the clear; use ldaps:// or start_tls")
	}
	if c.BaseDN == "" || !strings.Contains(c.UserFilter, "%s") {
		return errors.New("base_dn and a user_filter with %s are required")
	}
	if c.CAPEM != "" && !x509.NewCertPool().AppendCertsFromPEM([]byte(c.CAPEM)) {
		return errors.New("ca_pem holds no certificate")
	}
	for role := range c.RoleGroups {
		if _, ok := Roles[role]; !ok || role == RoleNone {
			return fmt.Errorf("role_groups: unknown role %q", role)
		}
	}
	if _, ok := Roles[c.DefaultRole]; c.DefaultRole != "" && !ok {
		return fmt.Errorf("unknown default_role %q", c.DefaultRole)
	}
	for _, g := range c.ClusterGroups {
		if _, ok := Roles[g.Role]; !ok || g.Role == RoleNone || g.Group == "" || g.Cluster == "" {
			return fmt.Errorf("cluster_groups: %q on cluster %q for group %q: a group, a cluster and a role are required", g.Role, g.Cluster, g.Group)
		}
	}
	if len(c.RoleGroups) == 0 && len(c.ClusterGroups) == 0 && c.DefaultRole == "" {
		return errors.New("map at least one group to a role (or set default_role)")
	}
	return nil
}

func (c *LDAPConfig) dial() (*ldap.Conn, error) {
	tc := &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: c.InsecureSkipVerify} //nolint:gosec // opt-in for labs
	if c.CAPEM != "" {
		pool := x509.NewCertPool()
		pool.AppendCertsFromPEM([]byte(c.CAPEM))
		tc.RootCAs = pool
	}
	if u := strings.TrimPrefix(strings.TrimPrefix(c.URL, "ldaps://"), "ldap://"); u != "" {
		tc.ServerName = strings.Split(strings.Split(u, "/")[0], ":")[0]
	}
	timeout := time.Duration(c.TimeoutSeconds) * time.Second
	conn, err := ldap.DialURL(c.URL, ldap.DialWithTLSConfig(tc), ldap.DialWithDialer(&net.Dialer{Timeout: timeout}))
	if err != nil {
		return nil, err
	}
	conn.SetTimeout(timeout)
	if strings.HasPrefix(c.URL, "ldap://") && c.StartTLS {
		if err := conn.StartTLS(tc); err != nil {
			conn.Close()
			return nil, err
		}
	}
	return conn, nil
}

// ldapAuth checks a user's password against the directory and returns the
// access from the user's groups.
func (c *LDAPConfig) ldapAuth(user, password string) (ldapAccess, error) {
	var none ldapAccess
	if password == "" {
		return none, store.ErrBadLogin // an empty password is an anonymous bind
	}
	conn, err := c.dial()
	if err != nil {
		return none, fmt.Errorf("connect: %w", err)
	}
	defer conn.Close()
	if c.BindDN != "" {
		if err := conn.Bind(c.BindDN, c.BindPassword); err != nil {
			return none, fmt.Errorf("service bind: %w", err)
		}
	}
	res, err := conn.Search(ldap.NewSearchRequest(c.BaseDN, ldap.ScopeWholeSubtree, ldap.NeverDerefAliases, 2, c.TimeoutSeconds, false,
		fmt.Sprintf(c.UserFilter, ldap.EscapeFilter(user)), []string{"dn", c.GroupAttribute}, nil))
	if err != nil {
		return none, fmt.Errorf("search: %w", err)
	}
	if len(res.Entries) != 1 {
		return none, store.ErrBadLogin
	}
	e := res.Entries[0]
	if err := conn.Bind(e.DN, password); err != nil {
		return none, store.ErrBadLogin
	}
	groups := map[string]bool{}
	for _, g := range e.GetAttributeValues(c.GroupAttribute) {
		groups[strings.ToLower(g)] = true
	}
	return c.accessOf(e.DN, groups)
}

// accessOf maps group DNs (lower case) to access. The highest role wins, in
// general and on each cluster.
func (c *LDAPConfig) accessOf(dn string, groups map[string]bool) (ldapAccess, error) {
	a := ldapAccess{DN: dn, Role: c.DefaultRole, Clusters: map[string]string{}}
	for _, r := range roleOrder {
		if g, ok := c.RoleGroups[r]; ok && groups[strings.ToLower(g)] {
			a.Role = r
			break
		}
	}
	for _, r := range roleOrder {
		for _, g := range c.ClusterGroups {
			if g.Role == r && a.Clusters[g.Cluster] == "" && groups[strings.ToLower(g.Group)] {
				a.Clusters[g.Cluster] = r
			}
		}
	}
	if a.Role == "" {
		if len(a.Clusters) == 0 {
			return a, errors.New("the user is in no group mapped to a role")
		}
		a.Role = RoleNone
	}
	return a, nil
}

// ldapLogin signs a user in through the directory and keeps a panel user
// with source ldap (for sessions, TOTP and the audit log).
func (s *Server) ldapLogin(ctx context.Context, user, password string) (*store.User, error) {
	c, err := s.ldapConfig(ctx)
	if err != nil {
		return nil, err
	}
	if !c.Enabled {
		return nil, errLDAPOff
	}
	if !userName.MatchString(user) || user == "admin" {
		return nil, store.ErrBadLogin
	}
	old, err := s.Store.GetUser(ctx, user)
	switch {
	case err == nil && old.Source != "ldap":
		return nil, store.ErrBadLogin // a local account of that name is not taken over
	case err == nil && old.Disabled:
		return nil, store.ErrBadLogin
	case err == nil && old.LockedUntil != "":
		if t, perr := time.Parse(time.RFC3339Nano, old.LockedUntil); perr == nil && time.Now().Before(t) {
			return nil, store.ErrLocked
		}
	case err != nil && !errors.Is(err, store.ErrNotFound):
		return nil, err
	}
	a, err := c.ldapAuth(user, password)
	if err != nil {
		if old != nil {
			s.Store.LoginFailed(ctx, user)
		}
		return nil, err
	}
	if old == nil || old.Role != a.Role {
		if err := s.Store.PutUser(ctx, store.User{Name: user, Role: a.Role, Source: "ldap"}, "", "ldap"); err != nil {
			return nil, err
		}
	}
	if err := s.Store.SetLDAPAccess(ctx, user, a.Clusters, "ldap"); err != nil {
		return nil, err
	}
	return s.Store.GetUser(ctx, user)
}

// settingNames are the settings the API reads and writes.
var settingNames = map[string]bool{"ldap": true, "bootstrap_token_disabled": true}

func (s *Server) getSetting(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("setting")
	if !settingNames[name] {
		writeErr(w, http.StatusNotFound, errors.New("unknown setting"))
		return
	}
	if name == "ldap" {
		c, err := s.ldapConfig(r.Context())
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		c.BindPassword = ""
		writeJSON(w, http.StatusOK, c)
		return
	}
	v, err := s.Store.Setting(r.Context(), name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"value": v})
}

func (s *Server) putSetting(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("setting")
	ctx := r.Context()
	switch name {
	case "ldap":
		c, err := s.decodeLDAP(r)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if c.BindPassword != "" {
			if err := s.Store.PutSealedSetting(ctx, "ldap_bind_password", c.BindPassword, actor(r)); err != nil {
				writeErr(w, http.StatusInternalServerError, err)
				return
			}
		}
		c.BindPassword, c.HasBindPassword = "", false
		b, _ := json.Marshal(c)
		if err := s.Store.PutSetting(ctx, "ldap", string(b), actor(r)); err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
	case "bootstrap_token_disabled":
		var req struct{ Value string }
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<12)).Decode(&req); err != nil || (req.Value != "true" && req.Value != "false") {
			writeErr(w, http.StatusBadRequest, errors.New(`value must be "true" or "false"`))
			return
		}
		if req.Value == "true" && !s.hasAdminUser(ctx) {
			writeErr(w, http.StatusBadRequest, errors.New("create an enabled admin user with a password first, or nobody can administer the panel"))
			return
		}
		if err := s.Store.PutSetting(ctx, name, req.Value, actor(r)); err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
	default:
		writeErr(w, http.StatusNotFound, errors.New("unknown setting"))
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) hasAdminUser(ctx context.Context) bool {
	users, _ := s.Store.Users(ctx)
	for _, u := range users {
		if u.Role == "admin" && !u.Disabled && u.Source == "local" {
			return true
		}
	}
	return false
}

// decodeLDAP reads a configuration from the body; a missing bind password
// keeps the stored one.
func (s *Server) decodeLDAP(r *http.Request) (*LDAPConfig, error) {
	var c LDAPConfig
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<16))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return nil, err
	}
	if c.GroupAttribute == "" {
		c.GroupAttribute = "memberOf"
	}
	return &c, c.validate()
}

// testLDAP: {config?, user?, password?}. Without a user it checks the
// connection and the service bind; with one it reports the role the user
// would get. Nothing is stored.
func (s *Server) testLDAP(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Config   *LDAPConfig `json:"config"`
		User     string      `json:"user"`
		Password string      `json:"password"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	stored, err := s.ldapConfig(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	c := stored
	if req.Config != nil {
		c = req.Config
		if c.BindPassword == "" && c.BindDN != "" {
			if c.URL != stored.URL || c.BindDN != stored.BindDN {
				writeErr(w, http.StatusBadRequest, errors.New("enter the bind password: the stored one is only sent to the stored address, for the stored bind DN"))
				return
			}
			c.BindPassword = stored.BindPassword
		}
		if c.GroupAttribute == "" {
			c.GroupAttribute = "memberOf"
		}
		if c.TimeoutSeconds <= 0 {
			c.TimeoutSeconds = 10
		}
	}
	c.Enabled = true
	if err := c.validate(); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	out := map[string]any{"ok": true}
	if req.User == "" {
		conn, err := c.dial()
		if err == nil {
			if c.BindDN != "" {
				err = conn.Bind(c.BindDN, c.BindPassword)
			}
			conn.Close()
		}
		if err != nil {
			out = map[string]any{"ok": false, "error": err.Error()}
		}
	} else {
		a, err := c.ldapAuth(req.User, req.Password)
		out["dn"], out["role"], out["clusters"] = a.DN, a.Role, a.Clusters
		if err != nil {
			out["ok"], out["error"] = false, err.Error()
		}
	}
	_ = s.Store.Audit(r.Context(), actor(r), "ldap.test", req.User, fmt.Sprint(out["ok"]))
	writeJSON(w, http.StatusOK, out)
}
