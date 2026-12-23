package controller

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/ctlbackup"
	"github.com/nos486/pgforge/internal/ctlha"
)

// Controller standby (plan §11.15, §13b.5): this controller serves its
// state to registered standby controllers, reports their health, and
// fences itself when a standby is promoted (on request, or when an agent
// answers that it follows a newer controller).

// PermReplicate is held only by standby replication tokens; no user role has it.
const PermReplicate = "controller.replicate"

const standbysSetting = ctlha.StandbysSetting

// StandbyReg is a registered standby controller.
type StandbyReg struct {
	Name        string `json:"name"`
	PublicKey   string `json:"public_key"`
	Fingerprint string `json:"fingerprint"`
	TokenSHA256 string `json:"token_sha256,omitempty"`
	AddedBy     string `json:"added_by"`
	AddedAt     string `json:"added_at"`
}

// standbyPull is the last pull of one standby (kept in memory).
type standbyPull struct {
	At      time.Time     `json:"-"`
	AtText  string        `json:"at"`
	From    string        `json:"from"`
	Bytes   int           `json:"bytes"`
	Error   string        `json:"error,omitempty"`
	Seconds float64       `json:"seconds"`
	Report  ctlha.Report  `json:"report"`
	Created string        `json:"archive_created,omitempty"`
	Took    time.Duration `json:"-"`
}

// agentEpoch is what one agent answered to the epoch announcement.
type agentEpoch struct {
	Cluster string `json:"cluster"`
	Node    string `json:"node"`
	Epoch   int64  `json:"epoch,omitempty"`
	Error   string `json:"error,omitempty"`
}

// ControllerHA is the controller's role and its view of its standbys.
type ControllerHA struct {
	// DataDir, ConfigDir and RegistryDir are what a replica archive holds.
	DataDir     string
	ConfigDir   string
	RegistryDir string
	// OnFence stops the background jobs that change anything.
	OnFence func()

	mu        sync.Mutex
	role      ctlha.Role
	pulls     map[string]*standbyPull
	agents    []agentEpoch
	announced time.Time
	snapMu    sync.Mutex // one replica archive at a time
}

// NewControllerHA loads the role file of a state directory.
func NewControllerHA(dataDir, configDir, registryDir string) (*ControllerHA, error) {
	r, err := ctlha.LoadRole(dataDir)
	if err != nil {
		return nil, err
	}
	return &ControllerHA{DataDir: dataDir, ConfigDir: configDir, RegistryDir: registryDir, role: r}, nil
}

// Role returns the current role.
func (h *ControllerHA) Role() ctlha.Role {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.role
}

// Writable reports whether the controller may change anything.
func (h *ControllerHA) Writable() bool {
	if h == nil {
		return true
	}
	return h.Role().Writable()
}

// FenceSelf demotes this controller in favour of a newer epoch.
func (h *ControllerHA) FenceSelf(epoch int64, reason string) (ctlha.Role, bool, error) {
	h.mu.Lock()
	cur := h.role
	if cur.Role == ctlha.RoleFenced && epoch <= cur.FencedBy {
		h.mu.Unlock()
		return cur, false, nil
	}
	r, err := ctlha.Fence(h.DataDir, epoch, reason)
	if err != nil {
		h.mu.Unlock()
		return cur, false, err
	}
	h.role = r
	fn := h.OnFence
	h.mu.Unlock()
	if fn != nil {
		fn()
	}
	return r, true, nil
}

// fencedRoutes may run on a fenced controller.
var fencedRoutes = map[string]bool{
	"POST /api/v1/logout":             true,
	"POST /api/v1/controller/replica": true,
	"POST /api/v1/controller/demote":  true,
}

// refuseWhenFenced answers 503 to changes on a demoted controller.
func (s *Server) refuseWhenFenced(w http.ResponseWriter, r *http.Request, pattern string) bool {
	if s.HA.Writable() || r.Method == http.MethodGet || r.Method == http.MethodHead || fencedRoutes[pattern] {
		return false
	}
	ro := s.HA.Role()
	writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("this controller is %s (superseded by epoch %d at %s); make changes on the active controller", ro.Role, ro.FencedBy, ro.FencedAt))
	return true
}

func (s *Server) standbys(ctx context.Context) ([]StandbyReg, error) {
	v, err := s.Store.Setting(ctx, standbysSetting)
	if err != nil || v == "" {
		return nil, err
	}
	var out []StandbyReg
	return out, json.Unmarshal([]byte(v), &out)
}

func (s *Server) saveStandbys(ctx context.Context, l []StandbyReg, actor string) error {
	sort.Slice(l, func(i, j int) bool { return l[i].Name < l[j].Name })
	b, err := json.Marshal(l)
	if err != nil {
		return err
	}
	return s.Store.PutSetting(ctx, standbysSetting, string(b), actor)
}

// standbyPrincipal authenticates a replication token.
func (s *Server) standbyPrincipal(ctx context.Context, tok string) (*Principal, error) {
	l, err := s.standbys(ctx)
	if err != nil {
		return nil, err
	}
	h := ctlha.TokenSHA256(tok)
	for _, sb := range l {
		if subtle.ConstantTimeCompare([]byte(h), []byte(sb.TokenSHA256)) == 1 {
			return &Principal{User: "standby:" + sb.Name, Role: "standby", Kind: "standby", Perms: []string{PermReplicate}}, nil
		}
	}
	return nil, errors.New("unauthorized")
}

func (s *Server) standbyReg(ctx context.Context, r *http.Request, name string) (*StandbyReg, error) {
	p := principalOf(r)
	if p == nil || p.User != "standby:"+name {
		return nil, errors.New("the token belongs to another standby")
	}
	l, err := s.standbys(ctx)
	if err != nil {
		return nil, err
	}
	for i := range l {
		if l[i].Name == name {
			return &l[i], nil
		}
	}
	return nil, errors.New("unknown standby")
}

// HAStatus is GET /api/v1/controller/ha.
type HAStatus struct {
	Role      ctlha.Role     `json:"role"`
	Standbys  []StandbyView  `json:"standbys"`
	Agents    []agentEpoch   `json:"agents"`
	Announced string         `json:"agents_checked_at,omitempty"`
	FourEyes  bool           `json:"four_eyes"`
	Checklist map[string]any `json:"promotion_checklist"`
}

// StandbyView is a registered standby and its last pull.
type StandbyView struct {
	StandbyReg
	LastPull *standbyPull `json:"last_pull,omitempty"`
	Stale    bool         `json:"stale"`
}

// standbyStale is how old the last pull may get before the standby counts as stale.
const standbyStale = 20 * time.Minute

func (s *Server) getControllerHA(w http.ResponseWriter, r *http.Request) {
	l, err := s.standbys(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	out := HAStatus{Role: ctlha.Role{Role: ctlha.RoleActive, Epoch: 1}, Standbys: []StandbyView{}, Agents: []agentEpoch{}, FourEyes: s.fourEyesActive(r.Context()),
		Checklist: map[string]any{
			"old_stopped":   "The old controller is stopped, unreachable from the nodes, or demoted by the promotion.",
			"address_moved": "The controller's name/address (panel URL, registry name, NTP source) moves to the standby host.",
			"loss_accepted": "Changes after the newest archive are lost unless the old controller is demoted first.",
		}}
	if s.HA != nil {
		out.Role = s.HA.Role()
		out.Role.CACert = ""
		s.HA.mu.Lock()
		for _, sb := range l {
			sb.TokenSHA256 = ""
			v := StandbyView{StandbyReg: sb, Stale: true}
			if p := s.HA.pulls[sb.Name]; p != nil {
				c := *p
				v.LastPull = &c
				v.Stale = c.Error != "" || time.Since(c.At) > standbyStale
			}
			out.Standbys = append(out.Standbys, v)
		}
		out.Agents = append(out.Agents, s.HA.agents...)
		if !s.HA.announced.IsZero() {
			out.Announced = s.HA.announced.UTC().Format(time.RFC3339)
		}
		s.HA.mu.Unlock()
	}
	writeJSON(w, http.StatusOK, out)
}

var sha256Hex = regexp.MustCompile(`^[a-f0-9]{64}$`)

// addStandby registers a standby from its registration file: {name,
// public_key, token_sha256}. The standby made its token itself, so nothing
// secret passes through the request, the approval or the audit log.
// Four-eyes: the standby receives every secret.
func (s *Server) addStandby(w http.ResponseWriter, r *http.Request) {
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	var req ctlha.Registration
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<14)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if err := ctlha.ValidName(req.Name); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if !sha256Hex.MatchString(req.TokenSHA256) {
		writeErr(w, http.StatusBadRequest, errors.New("token_sha256 must be 64 lower-case hex digits (from standby-registration.json)"))
		return
	}
	k, err := ctlbackup.ParseRecoveryKey([]byte(req.PublicKey))
	if err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("public_key: %w", err))
		return
	}
	if k.HasPrivate() {
		writeErr(w, http.StatusBadRequest, errors.New("public_key holds a private key: send only the registration file"))
		return
	}
	if !s.HA.Writable() {
		writeErr(w, http.StatusConflict, errors.New("only the active controller registers standbys"))
		return
	}
	l, err := s.standbys(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	for _, sb := range l {
		if sb.Name == req.Name {
			writeErr(w, http.StatusConflict, fmt.Errorf("standby %s is registered; remove it first to change its key", req.Name))
			return
		}
		if sb.TokenSHA256 == req.TokenSHA256 {
			writeErr(w, http.StatusConflict, errors.New("this token is already registered for another standby"))
			return
		}
	}
	reg := StandbyReg{Name: req.Name, PublicKey: strings.TrimSpace(string(k.MarshalPublic())), Fingerprint: k.Fingerprint(),
		TokenSHA256: req.TokenSHA256, AddedBy: actor(r), AddedAt: time.Now().UTC().Format(time.RFC3339)}
	if err := s.saveStandbys(r.Context(), append(l, reg), actor(r)); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "controller.standby.add", req.Name, "key "+reg.Fingerprint+": "+reason)
	reg.TokenSHA256 = ""
	writeJSON(w, http.StatusOK, reg)
}

func (s *Server) removeStandby(w http.ResponseWriter, r *http.Request) {
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	name := r.PathValue("sname")
	l, err := s.standbys(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	out := l[:0]
	found := false
	for _, sb := range l {
		if sb.Name == name {
			found = true
			continue
		}
		out = append(out, sb)
	}
	if !found {
		writeErr(w, http.StatusNotFound, fmt.Errorf("no standby %s", name))
		return
	}
	if err := s.saveStandbys(r.Context(), out, actor(r)); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if s.HA != nil {
		s.HA.mu.Lock()
		delete(s.HA.pulls, name)
		s.HA.mu.Unlock()
	}
	_ = s.Store.Audit(r.Context(), actor(r), "controller.standby.remove", name, reason)
	w.WriteHeader(http.StatusNoContent)
}

// replica answers a sealed archive of the whole controller state,
// encrypted to the calling standby's key.
func (s *Server) replica(w http.ResponseWriter, r *http.Request) {
	if s.HA == nil {
		writeErr(w, http.StatusConflict, errors.New("controller standby is not configured"))
		return
	}
	var req ctlha.ReplicaRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	ctx := r.Context()
	reg, err := s.standbyReg(ctx, r, req.Standby)
	if err != nil {
		writeErr(w, http.StatusForbidden, err)
		return
	}
	k, err := ctlbackup.ParseRecoveryKey([]byte(reg.PublicKey))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	start := time.Now()
	pull := &standbyPull{At: start, AtText: start.UTC().Format(time.RFC3339), From: clientIP(r), Report: req.Report}
	s.HA.snapMu.Lock()
	plain, m, err := ctlbackup.Create(ctx, ctlbackup.Options{Store: s.Store, DataDir: s.HA.DataDir, ConfigDir: s.HA.ConfigDir,
		RegistryDir: s.HA.RegistryDir, Version: s.Version})
	s.HA.snapMu.Unlock()
	var sealed []byte
	if err == nil {
		sealed, err = ctlbackup.Seal(plain, ctlbackup.Key{Recovery: k})
	}
	s.HA.mu.Lock()
	if s.HA.pulls == nil {
		s.HA.pulls = map[string]*standbyPull{}
	}
	prev := s.HA.pulls[req.Standby]
	if err != nil {
		pull.Error = err.Error()
	} else {
		pull.Bytes, pull.Created = len(sealed), m.CreatedAt
	}
	pull.Seconds = time.Since(start).Seconds()
	s.HA.pulls[req.Standby] = pull
	role := s.HA.role
	s.HA.mu.Unlock()
	if err != nil {
		s.Log.Warn("controller standby: archive failed", "standby", req.Standby, "err", err)
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	// Audit the first pull and every reconnection, not each periodic pull.
	if prev == nil || prev.Error != "" || time.Since(prev.At) > time.Hour {
		_ = s.Store.Audit(ctx, actor(r), "controller.replica", req.Standby,
			fmt.Sprintf("archive of %d clusters (%d bytes) to %s, key %s", len(m.Clusters), len(sealed), pull.From, reg.Fingerprint))
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set(ctlha.EpochHeader, strconv.FormatInt(role.Epoch, 10))
	w.Header().Set(ctlha.RoleHeader, role.Role)
	w.Header().Set(ctlha.VersionHeader, s.Version)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(sealed)
}

// demote fences this controller at a standby's request (its promotion).
func (s *Server) demote(w http.ResponseWriter, r *http.Request) {
	if s.HA == nil {
		writeErr(w, http.StatusConflict, errors.New("controller standby is not configured"))
		return
	}
	var req ctlha.DemoteRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<14)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if _, err := s.standbyReg(r.Context(), r, req.Standby); err != nil {
		writeErr(w, http.StatusForbidden, err)
		return
	}
	if strings.TrimSpace(req.Reason) == "" {
		writeErr(w, http.StatusBadRequest, errors.New("a reason is required"))
		return
	}
	cur := s.HA.Role()
	if req.Epoch <= cur.Epoch {
		writeErr(w, http.StatusConflict, fmt.Errorf("epoch %d does not supersede this controller's epoch %d", req.Epoch, cur.Epoch))
		return
	}
	if l := s.runningJobs(); len(l) > 0 && !req.Interrupt {
		writeJSON(w, http.StatusConflict, map[string]any{"error": "this controller works on: " + strings.Join(l, "; "), "running": l})
		return
	}
	ro, changed, err := s.HA.FenceSelf(req.Epoch, "promotion of standby "+req.Standby+": "+req.Reason)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if changed {
		_ = s.Store.Audit(r.Context(), actor(r), "controller.demote", "controller",
			fmt.Sprintf("fenced by epoch %d (standby %s is promoted): %s", req.Epoch, req.Standby, req.Reason))
		s.Log.Warn("controller demoted: read-only from now on", "by_epoch", req.Epoch, "standby", req.Standby)
	}
	writeJSON(w, http.StatusOK, ro)
}

// epochNode is an agent that reports the controller epoch it follows.
type epochNode interface {
	ControllerEpoch(ctx context.Context) (int64, error)
}

// AnnounceEpoch calls every agent once, so each node records this
// controller's epoch and refuses older controllers from then on.
func (s *Server) AnnounceEpoch(ctx context.Context) {
	if s.Connect == nil || s.HA == nil || !s.HA.Writable() {
		return
	}
	l, err := s.Store.ListClusters(ctx)
	if err != nil {
		return
	}
	var out []agentEpoch
	var mu sync.Mutex
	for _, row := range l {
		c, _, _, err := s.storedCluster(ctx, row.Name)
		if err != nil {
			continue
		}
		conn, err := s.Connect(c)
		if err != nil {
			out = append(out, agentEpoch{Cluster: c.Name, Error: err.Error()})
			continue
		}
		var wg sync.WaitGroup
		for _, sv := range c.Servers {
			n, ok := conn.Nodes[sv.Name].(epochNode)
			if !ok {
				continue
			}
			wg.Add(1)
			go func(name string, n epochNode) {
				defer wg.Done()
				cctx, cancel := context.WithTimeout(ctx, 20*time.Second)
				defer cancel()
				e, err := n.ControllerEpoch(cctx)
				a := agentEpoch{Cluster: c.Name, Node: name, Epoch: e}
				if err != nil {
					a.Error = err.Error()
				}
				mu.Lock()
				out = append(out, a)
				mu.Unlock()
			}(sv.Name, n)
		}
		wg.Wait()
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Cluster != out[j].Cluster {
			return out[i].Cluster < out[j].Cluster
		}
		return out[i].Node < out[j].Node
	})
	s.HA.mu.Lock()
	s.HA.agents, s.HA.announced = out, time.Now()
	s.HA.mu.Unlock()
}

// AnnounceLoop runs AnnounceEpoch at start and every interval.
func (s *Server) AnnounceLoop(ctx context.Context, every time.Duration) {
	if every <= 0 {
		return
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		s.AnnounceEpoch(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// AgentFenced is called when an agent refuses this controller's epoch.
func (s *Server) AgentFenced(newer int64) {
	if s.HA == nil {
		return
	}
	_, changed, err := s.HA.FenceSelf(newer, "an agent follows controller epoch "+strconv.FormatInt(newer, 10))
	if err != nil {
		s.Log.Error("controller fencing failed", "err", err)
		return
	}
	if changed {
		s.Log.Warn("an agent follows a newer controller: this controller is fenced and read-only", "epoch", newer)
		_ = s.Store.Audit(context.Background(), "system", "controller.demote", "controller",
			fmt.Sprintf("fenced: an agent follows controller epoch %d", newer))
	}
}

// haMetrics adds the role and standby series to /metrics.
func (s *Server) haMetrics(w io.Writer) {
	if s.HA == nil {
		return
	}
	ro := s.HA.Role()
	fmt.Fprint(w, "# HELP pgforge_controller_role The controller's role (1 for the current one).\n# TYPE pgforge_controller_role gauge\n")
	for _, r := range []string{ctlha.RoleActive, ctlha.RoleStandby, ctlha.RoleFenced} {
		v := 0
		if r == ro.Role {
			v = 1
		}
		fmt.Fprintf(w, "pgforge_controller_role{role=%q} %d\n", r, v)
	}
	fmt.Fprintf(w, "# HELP pgforge_controller_epoch The controller epoch (raised at every promotion).\n# TYPE pgforge_controller_epoch gauge\npgforge_controller_epoch %d\n", ro.Epoch)
	l, _ := s.standbys(context.Background())
	if len(l) == 0 {
		return
	}
	fmt.Fprint(w, "# HELP pgforge_controller_standby_last_sync_timestamp_seconds Last successful pull of each registered standby controller (0: none since start).\n# TYPE pgforge_controller_standby_last_sync_timestamp_seconds gauge\n")
	s.HA.mu.Lock()
	defer s.HA.mu.Unlock()
	for _, sb := range l {
		var ts int64
		if p := s.HA.pulls[sb.Name]; p != nil && p.Error == "" {
			ts = p.At.Unix()
		}
		fmt.Fprintf(w, "pgforge_controller_standby_last_sync_timestamp_seconds{standby=%q} %d\n", sb.Name, ts)
	}
	fmt.Fprint(w, "# HELP pgforge_controller_standby_registry_errors Tags the standby's last registry mirror run could not copy.\n# TYPE pgforge_controller_standby_registry_errors gauge\n")
	for _, sb := range l {
		n := 0
		if p := s.HA.pulls[sb.Name]; p != nil {
			if p.Report.Registry != nil {
				n = len(p.Report.Registry.Errors)
			}
			if n == 0 && p.Report.RegistryError != "" {
				n = 1
			}
		}
		fmt.Fprintf(w, "pgforge_controller_standby_registry_errors{standby=%q} %d\n", sb.Name, n)
	}
}

var _ epochNode = (*agent.Client)(nil)
