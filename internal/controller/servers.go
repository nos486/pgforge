package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// A change of the servers of a cluster can stop halfway: a new server never
// catches up, or the link to one goes. What PGForge knows about it is kept
// here, so that one Apply finishes the change or takes it back, and so that
// an Apply of a version with other servers changes the cluster in the order
// that keeps etcd and Patroni alive.

// serverState says which servers of a cluster are in place.
type serverState struct {
	// In is the last version whose servers were all in place, 0 when none was.
	In int `json:"in,omitempty"`
	// Open are the versions a change has tried to reach since, oldest first.
	Open []int `json:"open,omitempty"`
	// Replace are servers that were being rebuilt.
	Replace []string  `json:"replace,omitempty"`
	Since   time.Time `json:"since,omitzero"`
	Error   string    `json:"error,omitempty"`
}

func serversKey(cluster string) string { return "servers/" + cluster }

func (s *Server) serverState(ctx context.Context, name string) (serverState, error) {
	var st serverState
	v, err := s.Store.Setting(ctx, serversKey(name))
	if err != nil {
		return st, err
	}
	if v != "" {
		if err := json.Unmarshal([]byte(v), &st); err != nil {
			return st, err
		}
	}
	applied, err := s.appliedVersion(ctx, name)
	if len(st.Open) == 0 {
		st.In = max(st.In, applied) // other jobs change servers too, a DR switch for example
	}
	return st, err
}

func (s *Server) setServerState(ctx context.Context, name string, st serverState) error {
	b, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return s.Store.SetState(context.WithoutCancel(ctx), serversKey(name), string(b))
}

// serverChange is what has to happen to the servers of a cluster to bring it
// to a version.
type serverChange struct {
	state    serverState
	change   orchestrator.MembershipChange
	now      *spec.Cluster // every server that may run now
	versions []*spec.Cluster
	// elsewhere are leaving servers that another cluster uses by now.
	elsewhere map[string]string
}

// serverChangeTo compares after with what is in place. It returns nil for a
// cluster that has never been rolled out.
func (s *Server) serverChangeTo(ctx context.Context, name string, after *spec.Cluster, replace ...string) (*serverChange, error) {
	st, err := s.serverState(ctx, name)
	if err != nil || st.In == 0 {
		return nil, err
	}
	x := &serverChange{state: st}
	for _, v := range append([]int{st.In}, st.Open...) {
		ver, err := s.Store.GetVersion(ctx, name, v)
		if errors.Is(err, store.ErrNotFound) {
			if v == st.In {
				return nil, nil
			}
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("version %d: %w", v, err)
		}
		c, _, err := parseSpec(strings.NewReader(ver.Spec))
		if err != nil {
			return nil, fmt.Errorf("version %d: %w", v, err)
		}
		x.versions = append(x.versions, c)
	}
	x.change, x.now = orchestrator.OpenMembership(x.versions, after, append(slices.Clone(st.Replace), replace...))
	if len(x.change.Remove) == 0 {
		return x, nil
	}
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		if row.Name == name {
			continue
		}
		other, err := s.loadSpec(ctx, row.Name)
		if err != nil {
			return nil, err
		}
		for _, sv := range other.Servers {
			for _, n := range x.change.Remove {
				if old, _ := x.now.Server(n); old.IP == sv.IP {
					if x.elsewhere == nil {
						x.elsewhere = map[string]string{}
					}
					x.elsewhere[n] = row.Name
				}
			}
		}
	}
	return x, nil
}

// leaving are the servers that the change removes or rebuilds.
func (x *serverChange) leaving() []string {
	if x == nil {
		return nil
	}
	return slices.Concat(x.change.Remove, x.change.Replace)
}

// changeServers runs the change as part of a job. ro is the rollout of the
// target version; its settings are used, and it does not run here. When the
// change is only the first part of a job, the caller ends it (serversIn) with
// the rest: until then the newest applied version is not what the servers run.
func (s *Server) changeServers(ctx context.Context, x *serverChange, ro *orchestrator.Rollout, conn *orchestrator.Conn, name string, version int, opts orchestrator.MemberOptions, emit func(orchestrator.Event)) (orchestrator.Report, error) {
	nodes := maps.Clone(conn.Nodes)
	for _, v := range x.versions { // servers that leave, and the old address of a rebuilt one
		old, err := s.Connect(v)
		if err != nil {
			continue
		}
		for n, node := range old.Nodes {
			if _, ok := nodes[n]; !ok {
				nodes[n] = node
			}
		}
	}
	m := &orchestrator.Membership{
		Rollout: &orchestrator.Rollout{Cluster: ro.Cluster, Nodes: nodes, Probe: ro.Probe, Secrets: ro.Secrets, Options: ro.Options,
			HTTP: ro.HTTP, Patroni: ro.Patroni, Certs: ro.Certs, Kept: ro.Kept, OnEvent: emit},
		Before: x.now, Open: &x.change, Elsewhere: x.elsewhere, Etcd: etcdClient(conn), Member: opts, Certs: conn.Certs}
	if err := s.rememberUnfinished(ctx, m.Rollout); err != nil {
		return orchestrator.Report{}, err
	}
	// Written before the first step: the controller may stop in the middle.
	st := x.state
	st.Open = append(slices.DeleteFunc(slices.Clone(st.Open), func(v int) bool { return v == version }), version)
	st.Replace = slices.Compact(slices.Sorted(slices.Values(append(slices.Clone(st.Replace), x.change.Replace...))))
	if st.Since.IsZero() {
		st.Since = s.now().UTC()
	}
	st.Error = ""
	if err := s.setServerState(ctx, name, st); err != nil {
		return orchestrator.Report{}, err
	}
	rep := m.Run(ctx)
	switch {
	case rep.Error == "":
		x.state = st
		return rep, nil
	case m.Untouched:
		return rep, errors.Join(errors.New(rep.Error), s.setServerState(ctx, name, x.state))
	}
	x.state = st
	return rep, s.serversOpen(ctx, name, version, x, errors.New(rep.Error))
}

// serversOpen notes why a job ended before every server had the version it
// changes the servers to.
func (s *Server) serversOpen(ctx context.Context, name string, version int, x *serverChange, cause error) error {
	st := x.state
	st.Error = cause.Error()
	to := st.target()
	return errors.Join(fmt.Errorf("%w (the servers are between version %d and version %d: fix the cause, then apply version %d to finish the change or version %d to take it back)", cause, st.In, to, to, st.In),
		s.setServerState(ctx, name, st))
}

// target is the version that the open change leads to. Taking it back tried
// In last, and is still the same change.
func (st serverState) target() int {
	for _, v := range slices.Backward(st.Open) {
		if v != st.In {
			return v
		}
	}
	return st.In
}

// serversIn records that every server of a version is in place.
func (s *Server) serversIn(ctx context.Context, name string, version int) error {
	return s.setServerState(ctx, name, serverState{In: version})
}

// ServersView is a change of servers that did not finish, for the panel.
type ServersView struct {
	Version int       `json:"version"` // applying it finishes the change
	Back    int       `json:"back"`    // applying it takes the change back
	Since   time.Time `json:"since"`
	Error   string    `json:"error,omitempty"`
}

func (s *Server) serversView(ctx context.Context, name string) *ServersView {
	st, err := s.serverState(ctx, name)
	if err != nil || len(st.Open) == 0 {
		return nil
	}
	return &ServersView{Version: st.target(), Back: st.In, Since: st.Since, Error: st.Error}
}

// ApplyPlan is what POST /clusters/{name}/apply?dry_run=1 answers: what an
// Apply does to the servers of the cluster beside writing the files.
type ApplyPlan struct {
	Version int                           `json:"version"`
	Change  orchestrator.MembershipChange `json:"change"`
	Steps   []string                      `json:"steps"`
	Report  ValidationReport              `json:"report"`
}

func (s *Server) applyPlan(ctx context.Context, c *spec.Cluster, name string, version int, rep ValidationReport) (ApplyPlan, error) {
	p := ApplyPlan{Version: version, Steps: []string{}, Report: rep}
	x, err := s.serverChangeTo(ctx, name, c)
	if err != nil || x == nil || x.change.OnlyAdds() {
		return p, err
	}
	p.Change, p.Steps = x.change, x.change.Steps(x.now, c)
	return p, nil
}

func patroniOf(conn *orchestrator.Conn, secrets map[string]string) orchestrator.PatroniAPI {
	if conn.Patroni == nil && conn.HTTP != nil {
		return &patroni.Client{HTTP: conn.HTTP, Username: "patroni", Password: secrets["patroni_rest"]}
	}
	return conn.Patroni
}
