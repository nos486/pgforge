package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/spec"
)

// An Apply or a membership change goes on without a server that is off or
// copies the database (orchestrator.Left). What it left out is kept here, and
// LateLoop finishes those servers, and only those, when they are ready.

// lateServers are the servers of a cluster that do not run its version yet.
type lateServers struct {
	Version int `json:"version"`
	// From is the version they ran before, 0 when it is not known. It decides
	// whether a service restarts or only reloads.
	From int `json:"from,omitempty"`
	// Applied is the applied version when this was written. The job that wrote
	// it may have failed after its rollout.
	Applied int                          `json:"applied,omitempty"`
	Since   time.Time                    `json:"since"`
	Servers map[string]orchestrator.Left `json:"servers"`
	// Tries, Next and Error are about the last attempt to finish them.
	Tries int       `json:"tries,omitempty"`
	Next  time.Time `json:"next,omitzero"`
	Error string    `json:"error,omitempty"`
	// Held: only an Apply by a person goes on with them (HoldOperations).
	Held bool `json:"held,omitempty"`
	// Stopped is the same after a person stopped the job that finished them.
	Stopped bool `json:"stopped,omitempty"`
}

func lateKey(cluster string) string { return "late_servers/" + cluster }

// late returns the servers left for later, nil when there are none.
func (s *Server) late(ctx context.Context, cluster string) (*lateServers, error) {
	v, err := s.Store.Setting(ctx, lateKey(cluster))
	if err != nil || v == "" {
		return nil, err
	}
	var l lateServers
	if err := json.Unmarshal([]byte(v), &l); err != nil {
		return nil, err
	}
	if len(l.Servers) == 0 {
		return nil, nil
	}
	return &l, nil
}

func (s *Server) setLate(ctx context.Context, cluster string, l *lateServers) error {
	v := ""
	if l != nil && len(l.Servers) > 0 {
		b, err := json.Marshal(l)
		if err != nil {
			return err
		}
		v = string(b)
	}
	return s.Store.SetState(context.WithoutCancel(ctx), lateKey(cluster), v)
}

// keepLate records what a finished change left out. all is an apply, which
// worked on every other server; a membership change adds to the list, and
// does not release servers that wait for a person.
func (s *Server) keepLate(ctx context.Context, c *spec.Cluster, version, from int, left map[string]orchestrator.Left, all bool) error {
	kept, err := s.keptServer(ctx, c.Name)
	if err != nil {
		return err
	}
	left = withoutKept(left, kept)
	old, err := s.late(ctx, c.Name)
	if err != nil {
		return err
	}
	if old == nil && len(left) == 0 {
		return nil
	}
	applied, err := s.appliedVersion(ctx, c.Name)
	if err != nil {
		return err
	}
	l := &lateServers{Version: version, From: from, Applied: applied, Since: s.now().UTC(), Servers: maps.Clone(left)}
	if l.Servers == nil {
		l.Servers = map[string]orchestrator.Left{}
	}
	if old != nil {
		keeps := false
		for n, x := range old.Servers {
			_, again := l.Servers[n]
			if _, ok := c.Server(n); !ok || all && !again {
				continue
			}
			keeps = true
			if !again {
				l.Servers[n] = x
			}
		}
		if keeps {
			l.Since, l.From = old.Since, old.From
			if !all {
				l.Held, l.Stopped = old.Held, old.Stopped
			}
		}
	}
	return s.setLate(ctx, c.Name, l)
}

// keepLateSettings is keepLate for a change of settings, version, that was made
// on top of base. Finishing a server writes every file of a version, so this
// is only for a base that the servers run: anything else would bring saved
// changes that nobody applied. The next Apply then brings the files.
func (s *Server) keepLateSettings(ctx context.Context, c *spec.Cluster, version, base int, left map[string]orchestrator.Left, emit func(orchestrator.Event)) error {
	kept, err := s.keptServer(ctx, c.Name)
	if err != nil {
		return err
	}
	if left = withoutKept(left, kept); len(left) == 0 {
		return nil
	}
	runs, err := s.runsNow(ctx, c.Name)
	if err != nil {
		return err
	}
	who := strings.Join(slices.Sorted(maps.Keys(left)), ", ")
	if runs == base {
		emit(orchestrator.Event{Stage: "later", Status: orchestrator.Skipped, Detail: who + ": PGForge finishes this by itself when the server is ready"})
		return s.keepLate(ctx, c, version, base, left, false)
	}
	emit(orchestrator.Event{Stage: "later", Status: orchestrator.Skipped, Detail: fmt.Sprintf(
		"%s: gets the cluster's parameters when it starts, and its files with the next Apply. PGForge does not finish this by itself, because version %d also has saved changes that no Apply brought to the servers", who, version)})
	return nil
}

// finishedLate takes the servers a finishing rollout worked on off the list,
// except those it had to leave again.
func (s *Server) finishedLate(ctx context.Context, name string, done []string, left map[string]orchestrator.Left) error {
	l, err := s.late(ctx, name)
	if err != nil || l == nil {
		return err
	}
	for _, n := range done {
		delete(l.Servers, n)
	}
	maps.Copy(l.Servers, left)
	l.Tries, l.Next, l.Error = 0, time.Time{}, ""
	return s.setLate(ctx, name, l)
}

// appliedVersion is the version the servers of a cluster run, 0 when none was
// rolled out.
func (s *Server) appliedVersion(ctx context.Context, name string) (int, error) {
	applied, _, err := s.Store.LatestApplies(ctx)
	return applied[name].Version, err
}

// LateLoop finishes the servers that were left out until ctx ends.
func (s *Server) LateLoop(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.finishLate(ctx)
		}
	}
}

func (s *Server) finishLate(ctx context.Context) {
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return
	}
	var wg sync.WaitGroup
	for _, row := range rows {
		wg.Go(func() {
			if err := s.finishRotationOf(ctx, row.Name); err != nil && ctx.Err() == nil {
				s.Log.Warn("finish an unfinished rotation", "cluster", row.Name, "err", err)
			}
			if err := s.finishLateOf(ctx, row.Name); err != nil && ctx.Err() == nil {
				s.Log.Warn("finish the servers that were left out", "cluster", row.Name, "err", err)
			}
		})
	}
	wg.Wait()
}

func (s *Server) finishLateOf(ctx context.Context, name string) error {
	l, err := s.late(ctx, name)
	if err != nil || l == nil || l.Held || l.Stopped || s.Connect == nil || s.jobs.busy(name) || s.now().Before(l.Next) {
		return err
	}
	st, err := s.serverState(ctx, name)
	if err != nil || len(st.Open) > 0 {
		return err // a person decides which version it will be
	}
	if kept, err := s.keptServer(ctx, name); err != nil {
		return err
	} else if left := withoutKept(l.Servers, kept); len(left) < len(l.Servers) {
		l.Servers = left
		if err := s.setLate(ctx, name, l); err != nil || len(left) == 0 {
			return err
		}
	}
	version, err := s.appliedVersion(ctx, name)
	if err != nil {
		return err
	}
	switch l.Applied {
	case version: // the change that left them out ended with an error at its end
		version = l.Version
	case 0:
		version = max(version, l.Version)
	default: // that one, or a job in between such as a changed parameter
	}
	c, err := s.appliedSpec(ctx, name, version)
	if err != nil {
		return s.retryLate(ctx, name, err)
	}
	conn, secrets, err := s.connect(ctx, c)
	if err != nil {
		return err
	}
	ready := s.readyServers(ctx, c, conn, secrets, l)
	if len(ready) == 0 {
		return nil
	}
	run, err := s.rolloutJob(ctx, c, name, version, ready...)
	if err != nil {
		return err
	}
	reason := fmt.Sprintf("finish version %d on %s, left out since %s", version, strings.Join(ready, ", "), l.Since.Format(time.RFC3339))
	_, err = s.launchJob(ctx, "pgforge", "finish-servers", name, version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		primary, err := run(ctx, emit)
		if err != nil {
			return primary, errors.Join(err, s.retryLate(ctx, name, err))
		}
		return primary, nil
	})
	var busy errBusy
	if errors.As(err, &busy) {
		return nil // the next round
	}
	return err
}

// retryLate notes a failed attempt; the next one comes later each time, and
// none comes after a person stopped it.
func (s *Server) retryLate(ctx context.Context, name string, cause error) error {
	l, err := s.late(ctx, name)
	if err != nil || l == nil {
		return err
	}
	l.Tries++
	l.Next, l.Error = s.now().Add(min(time.Hour, time.Minute<<min(l.Tries, 6))).UTC(), cause.Error()
	if s.jobs.stoppedByHand(name) {
		l.Stopped, l.Next, l.Error = true, time.Time{}, ""
	}
	return s.setLate(ctx, name, l)
}

// readyServers are the servers of l that can be finished now.
func (s *Server) readyServers(ctx context.Context, c *spec.Cluster, conn *orchestrator.Conn, secrets map[string]string, l *lateServers) []string {
	var api orchestrator.PatroniAPI = conn.Patroni
	if api == nil && conn.HTTP != nil {
		api = &patroni.Client{HTTP: conn.HTTP, Username: "patroni", Password: secrets["patroni_rest"]}
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	etcd := sync.OnceValue(func() bool { return orchestrator.EtcdHealthy(ctx, c, conn.Probe) })
	var mu sync.Mutex
	var wg sync.WaitGroup
	var out []string
	for n, left := range l.Servers {
		sv, ok := c.Server(n)
		if !ok || conn.Nodes[n] == nil {
			continue
		}
		wg.Go(func() {
			if _, err := conn.Nodes[n].Facts(ctx); err != nil {
				return
			}
			switch left.Wait {
			case orchestrator.WaitEtcd:
				if !etcd() {
					return
				}
			case orchestrator.WaitBackup:
				if b, err := conn.Nodes[n].BackupStatus(ctx); err != nil || b.Running != "" || b.RunningRepo2 != "" || b.Testing {
					return
				}
			case orchestrator.WaitCopy, orchestrator.WaitDown, orchestrator.WaitPrimary:
				if api == nil {
					return
				}
				st, err := api.Node(ctx, fmt.Sprintf("https://%s:%d", sv.IP, c.Network.Ports.PatroniAPI))
				if err != nil || !(patroni.Member{State: st.State}).Up() || left.Wait == orchestrator.WaitPrimary && st.Role != "replica" {
					return
				}
			}
			mu.Lock()
			out = append(out, n)
			mu.Unlock()
		})
	}
	wg.Wait()
	slices.Sort(out)
	return out
}

// LateServer is one server that does not run the applied version yet.
type LateServer struct {
	Name string `json:"name"`
	orchestrator.Left
}

// LateView is what the panel shows about them.
type LateView struct {
	Version int          `json:"version"`
	Since   time.Time    `json:"since"`
	Servers []LateServer `json:"servers"`
	Error   string       `json:"error,omitempty"`
	Held    bool         `json:"held,omitempty"`
	Stopped bool         `json:"stopped,omitempty"`
}

func (l *lateServers) view() *LateView {
	if l == nil {
		return nil
	}
	v := &LateView{Version: l.Version, Since: l.Since, Error: l.Error, Held: l.Held, Stopped: l.Stopped}
	for n, x := range l.Servers {
		v.Servers = append(v.Servers, LateServer{n, x})
	}
	slices.SortFunc(v.Servers, func(a, b LateServer) int { return cmp.Compare(a.Name, b.Name) })
	return v
}
