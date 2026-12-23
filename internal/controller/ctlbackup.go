package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/ctlbackup"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// Controller backup and recovery (plan §11.15): the nightly encrypted archive
// is copied to the repository host and a second node of every cluster, and
// every node keeps the last desired state of its cluster so that a new
// controller can adopt the cluster when no archive is left.

// vaultNode is an agent that keeps controller archives and desired states.
type vaultNode interface {
	PutControllerBackup(ctx context.Context, name string, data []byte) error
	PutControllerState(ctx context.Context, st agent.ControllerState) error
}

// VaultSync is the desired-state copy status of one cluster.
type VaultSync struct {
	Cluster  string            `json:"cluster"`
	Version  int               `json:"version"`
	SyncedAt string            `json:"synced_at,omitempty"`
	Nodes    map[string]string `json:"nodes"` // node -> "ok" or the error
	// Newer is a later version that a server holds. It is not overwritten
	// before a person decides.
	Newer *NewerCopy `json:"newer,omitempty"`

	// saved is when Version was saved: a cluster that was removed and
	// installed again has the same version numbers.
	saved string
}

// NewerCopy is a version of a cluster that was saved after the newest one of
// this controller, which came back from an older backup.
type NewerCopy struct {
	Node      string `json:"node"`
	Version   int    `json:"version"`
	UpdatedAt string `json:"updated_at"`
	spec      string
}

type vaultState struct {
	mu     sync.Mutex
	status map[string]*VaultSync
}

func (v *vaultState) get(cluster string) *VaultSync {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.status == nil {
		return nil
	}
	if s, ok := v.status[cluster]; ok {
		c := *s
		return &c
	}
	return nil
}

func (v *vaultState) set(s *VaultSync) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.status == nil {
		v.status = map[string]*VaultSync{}
	}
	v.status[s.Cluster] = s
}

// newerVersion is the version of a cluster that its servers hold and this
// controller does not, or nil.
func (s *Server) newerVersion(cluster string) *NewerCopy {
	if vs := s.vault.get(cluster); vs != nil {
		return vs.Newer
	}
	return nil
}

func (v *vaultState) all() []VaultSync {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := []VaultSync{}
	for _, s := range v.status {
		out = append(out, *s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Cluster < out[j].Cluster })
	return out
}

func (s *Server) storedCluster(ctx context.Context, name string) (*spec.Cluster, string, int, error) {
	row, err := s.Store.GetCluster(ctx, name)
	if err != nil {
		return nil, "", 0, err
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		return nil, "", 0, err
	}
	return c, row.UpdatedAt, row.Version, nil
}

// SyncDesiredState copies the current desired state of every cluster to all
// its nodes, skipping clusters whose version every node already holds.
func (s *Server) SyncDesiredState(ctx context.Context) {
	if s.Connect == nil {
		return
	}
	l, err := s.Store.ListClusters(ctx)
	if err != nil {
		s.Log.Warn("desired-state copy", "err", err)
		return
	}
	for _, row := range l {
		prev := s.vault.get(row.Name)
		if prev != nil && prev.Version == row.Version && prev.saved == row.UpdatedAt && allOK(prev.Nodes) {
			continue
		}
		full, err := s.Store.GetCluster(ctx, row.Name)
		if err != nil {
			continue
		}
		c, _, err := parseSpec(strings.NewReader(full.Spec))
		if err != nil {
			continue
		}
		conn, err := s.Connect(c)
		if err != nil {
			s.Log.Warn("desired-state copy", "cluster", row.Name, "err", err)
			continue
		}
		// The first look of this process, or the last one found a newer version.
		if prev == nil || prev.Newer != nil {
			if n := newerCopy(ctx, c, conn, full); n != nil {
				if prev == nil {
					s.Log.Warn("the servers hold a newer version of this cluster than this controller", "cluster", c.Name, "version", n.Version, "saved", n.UpdatedAt, "ours", full.Version)
				}
				s.vault.set(&VaultSync{Cluster: c.Name, Version: full.Version, Nodes: map[string]string{}, Newer: n})
				continue
			}
		}
		st := agent.ControllerState{Cluster: c.Name, Version: full.Version, UpdatedAt: full.UpdatedAt, Spec: full.Spec}
		res := &VaultSync{Cluster: c.Name, Version: full.Version, Nodes: map[string]string{}, saved: full.UpdatedAt}
		var mu sync.Mutex
		var wg sync.WaitGroup
		// The copy on a server says whose data it holds, so it goes only to
		// servers that are this cluster's.
		bad, err := s.strangers(ctx, c, conn)
		if err != nil {
			s.Log.Warn("desired-state copy", "cluster", row.Name, "err", err)
			continue
		}
		for _, sv := range c.Servers {
			if bad[sv.Name] != nil {
				mu.Lock()
				res.Nodes[sv.Name] = "not copied: " + bad[sv.Name].Detail
				mu.Unlock()
				continue
			}
			n, ok := conn.Nodes[sv.Name].(vaultNode)
			if !ok {
				mu.Lock()
				res.Nodes[sv.Name] = "the agent cannot keep the desired state"
				mu.Unlock()
				continue
			}
			wg.Add(1)
			go func(name string, n vaultNode) {
				defer wg.Done()
				cctx, cancel := context.WithTimeout(ctx, 20*time.Second)
				defer cancel()
				msg := "ok"
				if err := n.PutControllerState(cctx, st); err != nil {
					msg = err.Error()
				}
				mu.Lock()
				res.Nodes[name] = msg
				mu.Unlock()
			}(sv.Name, n)
		}
		wg.Wait()
		res.SyncedAt = time.Now().UTC().Format(time.RFC3339)
		s.vault.set(res)
	}
}

// newerCopy asks the servers for a version that was saved after ours.
func newerCopy(ctx context.Context, c *spec.Cluster, conn *orchestrator.Conn, ours *store.ClusterRow) *NewerCopy {
	since, err := time.Parse(time.RFC3339Nano, ours.UpdatedAt)
	if err != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	var mu sync.Mutex
	var wg sync.WaitGroup
	var best *NewerCopy
	for _, sv := range c.Servers {
		n, ok := conn.Nodes[sv.Name].(interface {
			ControllerStates(ctx context.Context) ([]agent.ControllerState, error)
		})
		if !ok {
			continue
		}
		wg.Go(func() {
			l, err := n.ControllerStates(ctx)
			if err != nil {
				return
			}
			for _, st := range l {
				at, err := time.Parse(time.RFC3339Nano, st.UpdatedAt)
				if err != nil || st.Cluster != c.Name || !at.After(since) || st.Spec == ours.Spec {
					continue
				}
				mu.Lock()
				if best == nil || st.UpdatedAt > best.UpdatedAt {
					best = &NewerCopy{Node: sv.Name, Version: st.Version, UpdatedAt: st.UpdatedAt, spec: st.Spec}
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return best
}

// refuseOldVersion refuses work on a cluster while its servers hold a newer
// version than this controller, which came back from an older backup. The old
// version can have another primary site, other servers and older passwords.
// Saving a version of the cluster is the way to keep what this controller has.
func (s *Server) refuseOldVersion(w http.ResponseWriter, r *http.Request, pattern string) bool {
	action, ok := strings.CutPrefix(pattern, "POST /api/v1/clusters/{name}/")
	if !ok || permFor(r.Method, pattern) == PermRead || r.URL.Query().Get("dry_run") == "1" ||
		action == "newer-version" || action == "backups" || strings.HasSuffix(action, "/stop") {
		return false
	}
	name := r.PathValue("name")
	vs := s.vault.get(name)
	if vs == nil || vs.Newer == nil {
		return false
	}
	row, err := s.Store.GetCluster(r.Context(), name)
	if err != nil || row.Version != vs.Version {
		return false
	}
	writeErr(w, http.StatusConflict, fmt.Errorf("the servers hold version %d of this cluster, saved %s, and this controller came back from an older backup with version %d. Nothing was changed. Take the newer version over on the Overview page first, or save this controller's version again to keep it",
		vs.Newer.Version, vs.Newer.UpdatedAt, row.Version))
	return true
}

// takeNewerCopy makes the version that the servers hold the newest one of
// this controller. It changes no server.
func (s *Server) takeNewerCopy(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	name := r.PathValue("name")
	row, err := s.Store.GetCluster(r.Context(), name)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	vs := s.vault.get(name)
	if vs == nil || vs.Newer == nil || vs.Version != row.Version {
		writeErr(w, http.StatusConflict, errors.New("the servers hold no newer version than this controller"))
		return
	}
	n := vs.Newer
	c, text, err := parseSpec(strings.NewReader(n.spec))
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, fmt.Errorf("version %d on %s: %w", n.Version, n.Node, err))
		return
	}
	if c.Name != name {
		writeErr(w, http.StatusUnprocessableEntity, fmt.Errorf("the copy on %s is of cluster %q", n.Node, c.Name))
		return
	}
	need, err := generatedSecrets(c)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	have, err := s.Store.Secrets(r.Context(), name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	need = slices.DeleteFunc(need, func(x string) bool { _, ok := have[x]; return ok })
	if len(need) > 0 {
		// New values would not match the ones the servers use.
		writeErr(w, http.StatusConflict, fmt.Errorf("version %d uses %s, and the backup of this controller is older than that. Keep the version of this controller and make the change again, or bring the cluster in with \"pgforge adopt\" on a controller that does not know it: it reads the passwords from the servers",
			n.Version, strings.Join(need, ", ")))
		return
	}
	v, err := s.Store.PutCluster(r.Context(), name, text, row.Version, actor(r), fmt.Sprintf("version %d of %s, taken over from %s: %s", n.Version, n.UpdatedAt, n.Node, reason))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	s.vault.set(&VaultSync{Cluster: name, Version: row.Version, Nodes: map[string]string{}})
	writeJSON(w, http.StatusOK, map[string]any{"version": v})
}

func allOK(m map[string]string) bool {
	for _, v := range m {
		if v != "ok" {
			return false
		}
	}
	return len(m) > 0
}

// versionToCopy reports whether a cluster has another version than the last look.
func (s *Server) versionToCopy(ctx context.Context) bool {
	l, err := s.Store.ListClusters(ctx)
	return err == nil && slices.ContainsFunc(l, func(row store.ClusterRow) bool {
		prev := s.vault.get(row.Name)
		return prev == nil || prev.Version != row.Version
	})
}

// VaultSyncLoop runs SyncDesiredState every interval (and once at start).
func (s *Server) VaultSyncLoop(ctx context.Context, every time.Duration) {
	if every <= 0 || s.Connect == nil {
		return
	}
	t := time.NewTicker(every)
	defer t.Stop()
	// A new version goes to the servers at once. A controller that is lost
	// a moment later is restored without it, and learns of it only there.
	quick := time.NewTicker(min(every, 3*time.Second))
	defer quick.Stop()
	s.SyncDesiredState(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.SyncDesiredState(ctx)
		case <-quick.C:
			if s.versionToCopy(ctx) {
				s.SyncDesiredState(ctx)
			}
		}
	}
}

// backupTargets picks the repository host(s) and one more node, preferring a DB node.
func backupTargets(c *spec.Cluster) []string {
	var out []string
	seen := map[string]bool{}
	for _, sv := range c.With(spec.RoleRepo) {
		out = append(out, sv.Name)
		seen[sv.Name] = true
	}
	pick := func(cands []spec.Server) bool {
		for _, sv := range cands {
			if !seen[sv.Name] && !sv.Has(spec.RoleController) {
				out = append(out, sv.Name)
				seen[sv.Name] = true
				return true
			}
		}
		return false
	}
	if !pick(c.With(spec.RoleDB)) {
		pick(c.Servers)
	}
	return out
}

// ShipControllerBackup copies an archive to the backup targets of every cluster.
func (s *Server) ShipControllerBackup(ctx context.Context, name string, data []byte) []ctlbackup.ShipResult {
	out := []ctlbackup.ShipResult{}
	if s.Connect == nil {
		return out
	}
	l, err := s.Store.ListClusters(ctx)
	if err != nil {
		return append(out, ctlbackup.ShipResult{Error: err.Error()})
	}
	for _, row := range l {
		c, _, _, err := s.storedCluster(ctx, row.Name)
		if err != nil {
			out = append(out, ctlbackup.ShipResult{Cluster: row.Name, Error: err.Error()})
			continue
		}
		conn, err := s.Connect(c)
		if err != nil {
			out = append(out, ctlbackup.ShipResult{Cluster: row.Name, Error: err.Error()})
			continue
		}
		for _, node := range backupTargets(c) {
			r := ctlbackup.ShipResult{Cluster: c.Name, Node: node}
			n, ok := conn.Nodes[node].(vaultNode)
			if !ok {
				r.Error = "the agent cannot keep controller backups"
			} else {
				cctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
				if err := n.PutControllerBackup(cctx, name, data); err != nil {
					r.Error = err.Error()
				}
				cancel()
			}
			out = append(out, r)
		}
	}
	return out
}

// getControllerBackups reports the schedule, the last run and the local archives.
func (s *Server) getControllerBackups(w http.ResponseWriter, r *http.Request) {
	b := s.CtlBackup
	if b == nil {
		writeJSON(w, http.StatusOK, map[string]any{"configured": false, "files": []any{}, "state_sync": s.vault.all(), "extension_images": s.images.all()})
		return
	}
	files, err := ctlbackup.List(b.Dir)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if files == nil {
		files = []ctlbackup.BackupFile{}
	}
	out := map[string]any{"configured": b.Key() != nil, "dir": b.Dir, "at": b.At, "keep": b.Keep,
		"last": b.Last(), "files": files, "state_sync": s.vault.all(), "extension_images": s.images.all()}
	if k := b.Key(); k != nil {
		out["recipient"] = k.Fingerprint()
	}
	writeJSON(w, http.StatusOK, out)
}

// runControllerBackup writes an archive now. It needs X-PGForge-Reason and is audited.
func (s *Server) runControllerBackup(w http.ResponseWriter, r *http.Request) {
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	if s.CtlBackup == nil {
		writeErr(w, http.StatusConflict, errors.New("controller backups are not configured"))
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 30*time.Minute)
	defer cancel()
	res, err := s.CtlBackup.RunOnce(ctx, actor(r), reason)
	if errors.Is(err, ctlbackup.ErrRunning) || errors.Is(err, ctlbackup.ErrNoKey) {
		writeErr(w, http.StatusConflict, err)
		return
	}
	if err != nil {
		if res != nil {
			writeJSON(w, http.StatusUnprocessableEntity, res)
			return
		}
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}
