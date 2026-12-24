package controller

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/nos486/pgfort/internal/orchestrator"
	"github.com/nos486/pgfort/internal/render"
	"github.com/nos486/pgfort/internal/spec"
)

// FileChange is one rendered file that differs between two versions, with
// what Apply does about it (plan §8b.7: render → validate → diff → rollout).
type FileChange struct {
	Node   string   `json:"node"`
	Path   string   `json:"path"`
	Status string   `json:"status"` // changed | added | removed
	Action string   `json:"action"`
	Diff   []string `json:"diff,omitempty"` // "-old", "+new", " context"
}

// rolloutAction describes how Apply rolls a changed file out.
func rolloutAction(path string, prev, cur []byte) string {
	switch {
	case path == "/app/postgres/config/patroni.yml":
		return "Patroni reload on this node, replicas first and the primary last"
	case path == "/app/etcd/config/etcd.yml":
		return "etcd restart, one member at a time: followers first, the leader last, with health checks before and after"
	case path == "/app/pgbouncer/config/pgbouncer.ini":
		if keys := orchestrator.PgBouncerNeedsRestart(prev, cur); len(keys) > 0 && prev != nil {
			return "PgBouncer restart (" + strings.Join(keys, ", ") + "), one node at a time, the primary's last"
		}
		return "PgBouncer reload (SIGHUP), one node at a time"
	case path == "/app/pgbouncer/config/userlist.txt" || path == "/app/pgbouncer/config/pgbouncer_hba.conf":
		return "PgBouncer reload (SIGHUP)"
	case strings.HasPrefix(path, "/app/"+spec.EntryProject+"/config/"):
		return "the shared address loads its new routes (SIGHUP); other databases are not touched"
	case path == "/app/haproxy/config/haproxy.cfg":
		return "haproxy -c, hitless reload, VIP holder last; the previous file returns if pg_rw has no server UP"
	case path == "/app/keepalived/config/keepalived.conf":
		return "keepalived restart, the VIP holder last"
	case strings.HasPrefix(path, "/app/pgbackrest/") || strings.HasPrefix(path, "/app/"+spec.RepoProject("x")[:len(spec.RepoProject("x"))-1]):
		return "read by the next pgBackRest command; Apply runs pgbackrest check"
	case strings.HasSuffix(path, "nftables.nft"):
		return "nftables load with a 60-second rollback unless the controller still gets in"
	case strings.HasSuffix(path, "/firewalld.xml"):
		return "firewalld policy pgfort and reload, with a 60-second rollback unless the controller still gets in"
	case path == "/app/postgres/docker-compose.yml" || path == "/app/postgres/.env":
		return "PostgreSQL container replaced: replicas first, the primary after a switchover"
	case strings.HasSuffix(path, "docker-compose.yml") || strings.HasSuffix(path, "/.env"):
		return "container recreated by docker compose"
	case strings.HasPrefix(path, "/app/victoriametrics/") || strings.HasPrefix(path, "/app/vmalert/") || strings.HasPrefix(path, "/app/alertmanager/"):
		return "monitoring reload"
	default:
		return "written; used on the next start"
	}
}

// lineDiff is a small LCS diff with up to 3 lines of context.
func lineDiff(a, b []string) []string {
	n, m := len(a), len(b)
	if n*m > 4_000_000 {
		return []string{"(file too large to diff)"}
	}
	lcs := make([][]int, n+1)
	for i := range lcs {
		lcs[i] = make([]int, m+1)
	}
	for i := n - 1; i >= 0; i-- {
		for j := m - 1; j >= 0; j-- {
			if a[i] == b[j] {
				lcs[i][j] = lcs[i+1][j+1] + 1
			} else {
				lcs[i][j] = max(lcs[i+1][j], lcs[i][j+1])
			}
		}
	}
	var all []string
	i, j := 0, 0
	for i < n || j < m {
		switch {
		case i < n && j < m && a[i] == b[j]:
			all = append(all, " "+a[i])
			i, j = i+1, j+1
		case j < m && (i == n || lcs[i][j+1] >= lcs[i+1][j]):
			all = append(all, "+"+b[j])
			j++
		default:
			all = append(all, "-"+a[i])
			i++
		}
	}
	keep := make([]bool, len(all))
	for k, l := range all {
		if l[0] != ' ' {
			for c := max(0, k-3); c <= min(len(all)-1, k+3); c++ {
				keep[c] = true
			}
		}
	}
	var out []string
	gap := false
	for k, l := range all {
		if keep[k] {
			out = append(out, l)
			gap = false
		} else if !gap {
			out = append(out, "@@")
			gap = true
		}
	}
	return out
}

func filesByPath(c *spec.Cluster) (map[string]map[string][]byte, error) {
	out := map[string]map[string][]byte{}
	if c == nil {
		return out, nil
	}
	files, err := render.Cluster(c)
	if err != nil {
		return nil, err
	}
	for node, fl := range files {
		out[node] = map[string][]byte{}
		for _, f := range fl {
			out[node][f.Path] = f.Content
		}
	}
	return out, nil
}

// DiffVersions lists the rendered files that differ between two specs.
func DiffVersions(prev, cur *spec.Cluster) ([]FileChange, map[string]any, error) {
	a, err := filesByPath(prev)
	if err != nil {
		return nil, nil, err
	}
	b, err := filesByPath(cur)
	if err != nil {
		return nil, nil, err
	}
	var out []FileChange
	nodes := map[string]bool{}
	for n := range a {
		nodes[n] = true
	}
	for n := range b {
		nodes[n] = true
	}
	for node := range nodes {
		paths := map[string]bool{}
		for p := range a[node] {
			paths[p] = true
		}
		for p := range b[node] {
			paths[p] = true
		}
		for p := range paths {
			old, had := a[node][p]
			nw, has := b[node][p]
			if had && has && string(old) == string(nw) {
				continue
			}
			fc := FileChange{Node: node, Path: p, Status: "changed", Action: rolloutAction(p, old, nw)}
			switch {
			case !had:
				fc.Status = "added"
			case !has:
				fc.Status = "removed"
				fc.Action = "left on disk; no longer used"
			}
			fc.Diff = lineDiff(strings.Split(string(old), "\n"), strings.Split(string(nw), "\n"))
			out = append(out, fc)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Node != out[j].Node {
			return out[i].Node < out[j].Node
		}
		return out[i].Path < out[j].Path
	})
	var dcs map[string]any
	if prev != nil {
		live, _ := json.Marshal(render.DCSSettings(prev))
		var lm map[string]any
		_ = json.Unmarshal(live, &lm)
		dcs, _ = orchestrator.ClusterPatch(cur, lm)
	}
	return out, dcs, nil
}

// versionDiff compares two stored versions (default: the current one with
// the one before it).
func (s *Server) versionDiff(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	row, err := s.Store.GetCluster(r.Context(), name)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	to, from := row.Version, row.Version-1
	if v := r.URL.Query().Get("to"); v != "" {
		if to, err = strconv.Atoi(v); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
	}
	if v := r.URL.Query().Get("from"); v == "applied" {
		// From what the servers run now: everything the next Apply changes.
		if from, err = s.appliedVersion(r.Context(), name); err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
	} else if v != "" {
		if from, err = strconv.Atoi(v); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
	} else {
		from = to - 1
	}
	load := func(v int) (*spec.Cluster, error) {
		if v <= 0 {
			return nil, nil
		}
		ver, err := s.Store.GetVersion(r.Context(), name, v)
		if err != nil {
			return nil, err
		}
		c, _, err := parseSpec(strings.NewReader(ver.Spec))
		return c, err
	}
	prev, err := load(from)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	cur, err := load(to)
	if err != nil || cur == nil {
		writeStoreErr(w, errors.Join(err, store404(to)))
		return
	}
	files, dcs, err := DiffVersions(prev, cur)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"from": from, "to": to, "files": files, "dcs_patch": dcs})
}

func store404(v int) error { return fmt.Errorf("no version %d", v) }

// hbaSimulate answers "which pg_hba rule does this connection hit?" for the
// current version, or for a draft list of extra rules.
func (s *Server) hbaSimulate(w http.ResponseWriter, r *http.Request) {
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
	var req struct {
		Connection spec.HBAConnection `json:"connection"`
		ExtraHBA   *[]string          `json:"extra_hba,omitempty"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if req.ExtraHBA != nil {
		c.ExtraHBA = *req.ExtraHBA
	}
	rules := c.HBARules()
	rule, ok := spec.MatchHBA(rules, req.Connection)
	out := map[string]any{"rules": rules, "matched": ok}
	if ok {
		out["rule"] = rule
		out["allowed"] = rule.Method != "reject"
	} else {
		out["allowed"] = false
		out["note"] = "no rule matches: PostgreSQL rejects the connection"
	}
	writeJSON(w, http.StatusOK, out)
}
