package controller

import (
	"context"
	"errors"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/ctlbackup"
	"github.com/nos486/pgforge/internal/spec"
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
		if prev := s.vault.get(row.Name); prev != nil && prev.Version == row.Version && allOK(prev.Nodes) {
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
		st := agent.ControllerState{Cluster: c.Name, Version: full.Version, UpdatedAt: full.UpdatedAt, Spec: full.Spec}
		res := &VaultSync{Cluster: c.Name, Version: full.Version, Nodes: map[string]string{}}
		var mu sync.Mutex
		var wg sync.WaitGroup
		for _, sv := range c.Servers {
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

func allOK(m map[string]string) bool {
	for _, v := range m {
		if v != "ok" {
			return false
		}
	}
	return len(m) > 0
}

// VaultSyncLoop runs SyncDesiredState every interval (and once at start).
func (s *Server) VaultSyncLoop(ctx context.Context, every time.Duration) {
	if every <= 0 || s.Connect == nil {
		return
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		s.SyncDesiredState(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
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
