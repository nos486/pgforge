package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/dialer"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/sizing"
	"github.com/nos486/pgforge/internal/spec"
)

// Node membership (plan §11.25, §11.12): add, remove and replace nodes and
// change etcd members. Each change stores a new version and runs as a job;
// dry_run=1 returns the plan and the validation report instead.

// AddNodeRequest is the body of POST /clusters/{name}/nodes.
type AddNodeRequest struct {
	Server spec.Server `json:"server"`
	// NoFailoverUntilSynced keeps the new replica out of failover until it has caught up.
	NoFailoverUntilSynced bool  `json:"nofailover_until_synced,omitempty"`
	MaxLagBytes           int64 `json:"max_lag_bytes,omitempty"`
}

// ReplaceNodeRequest is the body of POST /clusters/{name}/nodes/{node}/replace.
type ReplaceNodeRequest struct {
	// IP of the new machine; empty keeps the old address.
	IP          string `json:"ip,omitempty"`
	MaxLagBytes int64  `json:"max_lag_bytes,omitempty"`
}

// EtcdMembersRequest is the body of PUT /clusters/{name}/etcd: the servers
// that should be etcd members afterwards (3 or 5).
type EtcdMembersRequest struct {
	Members []string `json:"members"`
}

// MembershipPlan is what dry_run=1 answers and what a 422 carries.
type MembershipPlan struct {
	Change orchestrator.MembershipChange `json:"change"`
	Steps  []string                      `json:"steps"`
	Report ValidationReport              `json:"report"`
}

func decodeBody(w http.ResponseWriter, r *http.Request, v any) error {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	return dec.Decode(v)
}

func (s *Server) addNode(w http.ResponseWriter, r *http.Request) {
	var req AddNodeRequest
	if err := decodeBody(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	sv := req.Server
	sv.EtcdJoin = false
	s.membership(w, r, "node-add", nil, orchestrator.MemberOptions{NoFailoverUntilSynced: req.NoFailoverUntilSynced, MaxLagBytes: req.MaxLagBytes},
		func(c *spec.Cluster) error {
			if sv.Name == "" || net.ParseIP(sv.IP) == nil {
				return errors.New("the new server needs a name and an IP address")
			}
			if _, ok := c.Server(sv.Name); ok {
				return fmt.Errorf("server %q already exists; use replace to rebuild it", sv.Name)
			}
			c.Servers = append(c.Servers, sv)
			sizing.SetShm(c.Servers[len(c.Servers)-1:])
			return nil
		})
}

func (s *Server) removeNode(w http.ResponseWriter, r *http.Request) {
	node := r.PathValue("node")
	wipe := r.URL.Query().Get("wipe") == "1"
	s.membership(w, r, "node-remove", nil, orchestrator.MemberOptions{Wipe: wipe}, func(c *spec.Cluster) error {
		if _, ok := c.Server(node); !ok {
			return fmt.Errorf("no server %q", node)
		}
		c.Servers = slices.DeleteFunc(c.Servers, func(x spec.Server) bool { return x.Name == node })
		return nil
	})
}

func (s *Server) replaceNode(w http.ResponseWriter, r *http.Request) {
	node := r.PathValue("node")
	var req ReplaceNodeRequest
	if r.ContentLength != 0 {
		if err := decodeBody(w, r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
	}
	s.membership(w, r, "node-replace", []string{node}, orchestrator.MemberOptions{MaxLagBytes: req.MaxLagBytes}, func(c *spec.Cluster) error {
		for i := range c.Servers {
			if c.Servers[i].Name != node {
				continue
			}
			if req.IP != "" {
				if net.ParseIP(req.IP) == nil {
					return fmt.Errorf("invalid IP %q", req.IP)
				}
				c.Servers[i].IP = req.IP
			}
			return nil
		}
		return fmt.Errorf("no server %q", node)
	})
}

func (s *Server) setEtcdMembers(w http.ResponseWriter, r *http.Request) {
	var req EtcdMembersRequest
	if err := decodeBody(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	s.membership(w, r, "etcd-members", nil, orchestrator.MemberOptions{}, func(c *spec.Cluster) error {
		for _, n := range req.Members {
			if _, ok := c.Server(n); !ok {
				return fmt.Errorf("no server %q", n)
			}
		}
		for i := range c.Servers {
			sv := &c.Servers[i]
			want := slices.Contains(req.Members, sv.Name)
			sv.Roles = slices.DeleteFunc(sv.Roles, func(x spec.Role) bool { return x == spec.RoleEtcd })
			if want {
				sv.Roles = append(sv.Roles, spec.RoleEtcd)
			} else {
				sv.EtcdJoin = false
			}
		}
		return nil
	})
}

// membership turns a spec edit into a stored version and a job.
func (s *Server) membership(w http.ResponseWriter, r *http.Request, kind string, replace []string, opts orchestrator.MemberOptions, mutate func(*spec.Cluster) error) {
	name := r.PathValue("name")
	dry := r.URL.Query().Get("dry_run") == "1"
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" && !dry {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	row, err := s.Store.GetCluster(r.Context(), name)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	before, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	after, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if err := mutate(after); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	after.ApplyDefaults()
	if err := s.checkSpecAccess(r.Context(), principalOf(r), before, after); err != nil {
		writeAccessErr(w, err)
		return
	}
	ch, err := orchestrator.DiffMembership(before, after, replace)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if ch.Empty() {
		writeErr(w, http.StatusBadRequest, errors.New("nothing changes"))
		return
	}
	orchestrator.MarkEtcdJoin(after, ch)
	// What runs now can be another version, and a change before this one may
	// not have finished.
	x, err := s.serverChangeTo(r.Context(), name, after, replace...)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if x == nil {
		x = &serverChange{state: serverState{In: row.Version}, now: before, versions: []*spec.Cluster{before}}
	}
	x.change = x.change.With(ch).Of(x.now)
	if err := s.refuseKept(r.Context(), name, x); err != nil {
		writeErr(w, http.StatusConflict, err)
		return
	}
	plan := MembershipPlan{Change: x.change, Steps: x.change.Steps(x.now, after), Report: s.report(r.Context(), after)}
	if plan.Report.Blocked {
		writeJSON(w, http.StatusUnprocessableEntity, plan)
		return
	}
	if dry {
		writeJSON(w, http.StatusOK, plan)
		return
	}
	if s.Connect == nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("agent connections are not configured"))
		return
	}
	conn, secrets, err := s.connect(r.Context(), after)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	text, err := yaml.Marshal(after)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	who, version := actor(r), 0
	store := func(ctx context.Context) (int, error) {
		var err error
		version, err = s.Store.PutCluster(ctx, name, string(text), row.Version, who, reason)
		return version, err
	}
	confirm := s.operatorConfirm(operatorAddr(r)) // dropped when the admin networks are the ones that run
	if x.change.Empty() {                         // a server that was only saved, and never rolled out
		s.startJobStoring(w, r, kind, name, reason, store, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
			opt := s.ApplyOptions
			opt.BeforeFirewallConfirm = confirm
			run, err := s.rolloutJobWith(ctx, after, name, version, opt)
			if err != nil {
				return "", err
			}
			return run(ctx, emit)
		})
		return
	}
	ro := &orchestrator.Rollout{Cluster: after, Nodes: conn.Nodes, Probe: conn.Probe, Secrets: secrets, Options: s.ApplyOptions, HTTP: conn.HTTP, Patroni: patroniOf(conn, secrets), Certs: conn.Certs}
	// A change of servers rolls the whole newest version out, and that can
	// carry admin networks that were saved and never rolled out.
	ro.Options.BeforeFirewallConfirm = s.operatorConfirmFor(r.Context(), name, after, operatorAddr(r))
	s.startJobStoring(w, r, kind, name, reason, store, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		if err := s.settle(ctx, ro, conn, jobAhead{leaving: x.leaving()}, emit); err != nil {
			return "", fmt.Errorf("%w (no server was changed; the new version is stored, and Apply makes the change)", err)
		}
		noteStored(ctx, name, s.sameButServers(ctx, name, row.Version, after), version)
		rep, err := s.changeServers(ctx, x, ro, conn, name, version, opts, emit)
		if err != nil {
			return rep.Primary, err
		}
		return rep.Primary, errors.Join(s.serversIn(ctx, name, version), s.keepLate(ctx, after, version, row.Version, rep.Left, false))
	})
}

// sameButServers returns the applied version when it differs from after in the
// servers only, and stored otherwise. A change of servers that did not start
// has left a version that nothing runs; the change that ends it brings all of
// the applied version along, and that one must not stay the applied one.
func (s *Server) sameButServers(ctx context.Context, name string, stored int, after *spec.Cluster) int {
	v, err := s.appliedVersion(ctx, name)
	if err != nil || v == 0 || v == stored {
		return stored
	}
	ver, err := s.Store.GetVersion(ctx, name, v)
	if err != nil {
		return stored
	}
	runs, _, err := parseSpec(strings.NewReader(ver.Spec))
	if err != nil {
		return stored
	}
	runs.ApplyDefaults()
	a, b := *runs, *after
	a.Servers, b.Servers = nil, nil
	x, xerr := yaml.Marshal(&a)
	y, yerr := yaml.Marshal(&b)
	if xerr != nil || yerr != nil || string(x) != string(y) {
		return stored
	}
	return v
}

func etcdClient(conn *orchestrator.Conn) orchestrator.EtcdAPI {
	if conn.Etcd != nil {
		return conn.Etcd
	}
	if conn.HTTP != nil {
		return orchestrator.EtcdHTTP{Client: conn.HTTP}
	}
	return nil
}

// NodeView is one server with its live state.
type NodeView struct {
	Name     string                   `json:"name"`
	IP       string                   `json:"ip"`
	Roles    []spec.Role              `json:"roles"`
	Agent    string                   `json:"agent,omitempty"` // agent version, empty when it does not answer
	AgentErr string                   `json:"agent_error,omitempty"`
	Patroni  *patroni.Member          `json:"patroni,omitempty"`
	Etcd     *orchestrator.EtcdMember `json:"etcd,omitempty"`
	EtcdOK   bool                     `json:"etcd_healthy,omitempty"`
}

// listNodes is the membership view: every server of the spec with its
// agent, Patroni member and etcd member, plus members the spec does not know.
func (s *Server) listNodes(w http.ResponseWriter, r *http.Request) {
	row, err := s.Store.GetCluster(r.Context(), r.PathValue("name"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	out := map[string]any{"cluster": c.Name, "version": row.Version}
	views := make([]NodeView, len(c.Servers))
	for i, sv := range c.Servers {
		views[i] = NodeView{Name: sv.Name, IP: sv.IP, Roles: sv.Roles}
	}
	out["servers"] = views
	if s.Connect == nil {
		out["error"] = "agent connections are not configured"
		writeJSON(w, http.StatusOK, out)
		return
	}
	conn, secrets, err := s.connect(r.Context(), c)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for i, sv := range c.Servers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n := conn.Nodes[sv.Name]
			if n == nil {
				views[i].AgentErr = "no connection"
				return
			}
			f, err := n.Facts(ctx)
			if err != nil {
				views[i].AgentErr = err.Error()
				return
			}
			views[i].Agent = f.AgentVer
			if views[i].Agent == "" {
				views[i].Agent = "unknown"
			}
		}()
	}
	var (
		members             *patroni.Cluster
		etcd                []orchestrator.EtcdMember
		patroniErr, etcdErr error
	)
	api := conn.Patroni
	if api == nil && conn.HTTP != nil {
		api = &patroni.Client{HTTP: conn.HTTP, Username: "patroni", Password: secrets["patroni_rest"]}
	}
	if api != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dbs := c.With(spec.RoleDB)
			members, patroniErr = dialer.First(ctx, len(dbs), func(ctx context.Context, i int) (*patroni.Cluster, error) {
				return api.Cluster(ctx, fmt.Sprintf("https://%s:%d", dbs[i].IP, c.Network.Ports.PatroniAPI))
			})
		}()
	}
	voters := c.With(spec.RoleEtcd)
	e := etcdClient(conn)
	if e != nil && len(voters) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			etcd, etcdErr = dialer.First(ctx, len(voters), func(ctx context.Context, i int) ([]orchestrator.EtcdMember, error) {
				return e.Members(ctx, fmt.Sprintf("https://%s:%d", voters[i].IP, c.Network.Ports.EtcdClient))
			})
		}()
		for i := range views {
			sv, _ := c.Server(views[i].Name)
			if !sv.Has(spec.RoleEtcd) || conn.Probe == nil {
				continue
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				code, body, err := conn.Probe.Get(ctx, fmt.Sprintf("https://%s:%d/health", sv.IP, c.Network.Ports.EtcdClient))
				views[i].EtcdOK = err == nil && code == http.StatusOK && strings.Contains(string(body), `"health":"true"`)
			}()
		}
	}
	wg.Wait()

	if patroniErr != nil {
		out["patroni_error"] = patroniErr.Error()
	} else if members != nil {
		for i := range views {
			if m, ok := members.Member(views[i].Name); ok {
				views[i].Patroni = &m
			}
		}
	}
	if etcdErr != nil {
		out["etcd_error"] = etcdErr.Error()
	} else if e != nil && len(voters) > 0 {
		var unknown []orchestrator.EtcdMember
		for _, m := range etcd {
			found := false
			for i := range views {
				peer := fmt.Sprintf("https://%s:%d", views[i].IP, c.Network.Ports.EtcdPeer)
				if m.Name == views[i].Name || slices.Contains(m.PeerURLs, peer) {
					mm := m
					views[i].Etcd, found = &mm, true
				}
			}
			if !found {
				unknown = append(unknown, m)
			}
		}
		out["etcd_unknown_members"] = unknown
	}
	writeJSON(w, http.StatusOK, out)
}
