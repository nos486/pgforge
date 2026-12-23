package controller

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strings"

	"github.com/nos486/pgforge/internal/bootstrap"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/sizing"
	"github.com/nos486/pgforge/internal/spec"
)

// Preparing a machine from the panel, so that a server is added or rebuilt
// without the command line: the controller logs in to the new machine over
// SSH and installs what the first setup installs (Docker, the directories,
// the certificate, the agent). Nothing of the cluster changes and no version
// is stored; afterwards "add" or "replace" finds the agent and does the rest.
//
// The SSH login is part of this request only. It lives in memory for the
// length of the job and is never stored or logged; that is why it is not a
// field of the add and replace requests, which a second person may have to
// approve and which are kept for that.

// PrepareNodeRequest is the body of POST /clusters/{name}/nodes/prepare.
type PrepareNodeRequest struct {
	// Server is the machine to add. For a rebuild, Replace names the server
	// and IP is the address of the new machine (empty: the same address).
	Server  spec.Server `json:"server"`
	Replace string      `json:"replace,omitempty"`
	IP      string      `json:"ip,omitempty"`
	SSH     SetupSSH    `json:"ssh"`
	// HostKey is the fingerprint the check of the machine showed.
	HostKey string `json:"host_key"`
	// Small accepts a machine below the size its roles need.
	Small bool `json:"small,omitempty"`
}

// withServer is the stored cluster with the machine of req in it.
func withServer(c *spec.Cluster, req PrepareNodeRequest) (*spec.Server, error) {
	if req.Replace != "" {
		for i := range c.Servers {
			if c.Servers[i].Name != req.Replace {
				continue
			}
			if c.Servers[i].Has(spec.RoleController) || c.Servers[i].Has(spec.RoleRepo) {
				return nil, fmt.Errorf("%s runs the panel or keeps the backups; it is not rebuilt this way", req.Replace)
			}
			if req.IP != "" {
				if net.ParseIP(req.IP) == nil {
					return nil, fmt.Errorf("invalid IP %q", req.IP)
				}
				c.Servers[i].IP = req.IP
			}
			return &c.Servers[i], nil
		}
		return nil, fmt.Errorf("no server %q", req.Replace)
	}
	sv := req.Server
	sv.EtcdJoin = false
	if sv.Name == "" || net.ParseIP(sv.IP) == nil {
		return nil, errors.New("the new server needs a name and an IP address")
	}
	if _, ok := c.Server(sv.Name); ok {
		return nil, fmt.Errorf("server %q already exists; rebuild it instead", sv.Name)
	}
	c.Servers = append(c.Servers, sv)
	sizing.SetShm(c.Servers[len(c.Servers)-1:])
	return &c.Servers[len(c.Servers)-1], nil
}

func (s *Server) prepareNode(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var req PrepareNodeRequest
	if err := decodeBody(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	if s.Connect == nil || s.CA == nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("agent connections are not configured"))
		return
	}
	if strings.TrimSpace(req.SSH.Key) == "" && req.SSH.Password == "" {
		writeErr(w, http.StatusBadRequest, errors.New("a private key or a password is required"))
		return
	}
	if req.HostKey == "" {
		writeErr(w, http.StatusBadRequest, errors.New("the machine was not checked; check it first"))
		return
	}
	row, err := s.Store.GetCluster(r.Context(), name)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	at, err := withServer(c, req)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	for _, o := range c.Servers {
		if o.Name != at.Name && o.IP == at.IP {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("%s is the address of %s", at.IP, o.Name))
			return
		}
	}
	if who, taken := s.nodeOf(r.Context(), at.IP); taken && who != name+"/"+at.Name {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("%s is already the server %s", at.IP, who))
		return
	}
	c.ApplyDefaults()
	sv, _ := c.Server(at.Name)
	if rep := s.report(r.Context(), c); rep.Blocked {
		writeJSON(w, http.StatusUnprocessableEntity, rep)
		return
	}
	if !req.Small {
		for _, line := range tooSmall(c) {
			if strings.HasPrefix(line, sv.Name+" ") || strings.HasPrefix(line, sv.Name+":") {
				writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"small": []string{line},
					"error": "the machine is smaller than its roles need: " + line + ". Use a larger machine, or confirm that this is a test setup"})
				return
			}
		}
	}
	// The controller's server lets the machine in before the cluster knows
	// it. That ruleset is the one the servers run plus this one address:
	// the newest stored version may hold changes nobody rolled out yet, and
	// a rebuild on a new address keeps the old address until the change.
	guest := withGuest(s.confirmedSpec(r.Context(), name), sv)
	conn, _, err := s.connect(r.Context(), c)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	dial, login, pin := s.setupDial(), req.SSH, req.HostKey
	opts := bootstrap.Options{AllowSmall: req.Small, Packages: s.Packages}
	s.startJob(w, r, "node-prepare", name, row.Version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		// The machine pulls its agent from the registry before it belongs to
		// a stored version.
		s.registryJoining(sv.IP, name+"/"+sv.Name)
		defer s.registryJoining(sv.IP, "")
		if guest != nil {
			if err := s.openController(ctx, guest, conn, s.ApplyOptions, emit); err != nil {
				return "", err
			}
		}
		if err := s.bootstrapOne(ctx, c, sv, conn, dial, login, pin, opts, emit); err != nil {
			return "", fmt.Errorf("preparing %s failed; nothing of the cluster changed. Fix what the step reports and prepare it again: %w", sv.Name, err)
		}
		return "", nil
	})
}

// registryJoining lets a machine that is being prepared pull from the
// registry; an empty who ends that.
func (s *Server) registryJoining(ip, who string) {
	rs := &s.registry
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if who == "" {
		delete(rs.joining, ip)
		return
	}
	if rs.joining == nil {
		rs.joining = map[string]string{}
	}
	rs.joining[ip] = who
}

// withGuest is the running version with the address of a machine that is
// being prepared let in; nil when nothing runs yet or the address is in it.
func withGuest(run *spec.Cluster, sv spec.Server) *spec.Cluster {
	if run == nil || slices.ContainsFunc(run.Servers, func(o spec.Server) bool { return o.IP == sv.IP }) {
		return nil
	}
	run.Servers = append(run.Servers, spec.Server{Name: sv.Name + "-joining", IP: sv.IP, Roles: sv.Roles})
	run.ApplyDefaults()
	return run
}
