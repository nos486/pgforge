package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/tune"
)

// ReplicationChange edits the replication policy; absent fields stay as they are.
type ReplicationChange struct {
	// WALLimit is max_slot_wal_keep_size, for example 300GB.
	WALLimit *string `json:"wal_limit,omitempty"`
	// SlotTTL is patroni.member_slots_ttl: how long the WAL of an
	// unreachable replica is kept, within WALLimit.
	SlotTTL *string `json:"slot_ttl,omitempty"`
	// ROMaxLag takes a replica out of the read-only pool while it is further behind.
	ROMaxLag *string `json:"ro_max_lag,omitempty"`
	// ArchiveQueue is backup.archive_push_queue_max.
	ArchiveQueue *string `json:"archive_queue,omitempty"`
	// Weak sets the weak_network mark per server.
	Weak map[string]bool `json:"weak,omitempty"`
}

// ReplicationPolicy is the stored policy.
type ReplicationPolicy struct {
	WALLimit     string           `json:"wal_limit"`
	SlotTTL      string           `json:"slot_ttl"`
	ROMaxLag     string           `json:"ro_max_lag"`
	ArchiveQueue string           `json:"archive_queue,omitempty"` // empty without a repository
	HasArchive   bool             `json:"has_archive"`
	SyncMode     string           `json:"synchronous_mode"`
	Budget       render.WALBudget `json:"budget"`
}

// ReplicationServer is one database server with its live state.
type ReplicationServer struct {
	Name        string `json:"name"`
	WeakNetwork bool   `json:"weak_network"`
	Etcd        bool   `json:"etcd"`
	Role        string `json:"role,omitempty"`
	State       string `json:"state,omitempty"`
	// Status: primary, streaming, catching-up, away, needs-archive, needs-rebuild, unknown.
	Status  string            `json:"status"`
	Detail  string            `json:"detail"`
	Replica *agent.ReplicaWAL `json:"replica,omitempty"`
	Disk    *agent.FSUsage    `json:"disk,omitempty"`
	// WALBytes is the size of pg_wal; FreeAtLimit is the disk space left once
	// pg_wal has grown to the budget's peak (negative: it does not fit).
	WALBytes    int64  `json:"wal_bytes,omitempty"`
	FreeAtLimit *int64 `json:"free_at_limit,omitempty"`
	Error       string `json:"error,omitempty"`
}

// ReplicationView is GET /api/v1/clusters/{name}/replication.
type ReplicationView struct {
	Version  int                 `json:"version"`
	Policy   ReplicationPolicy   `json:"policy"`
	Primary  string              `json:"primary,omitempty"`
	Rate     float64             `json:"wal_rate_bytes_per_second"`
	PeakRate float64             `json:"wal_peak_rate_bytes_per_second"`
	Servers  []ReplicationServer `json:"servers"`
	Findings []spec.Finding      `json:"findings"`
}

type walNode interface {
	WAL(ctx context.Context) (*agent.WALReport, error)
}

// slotName is the replication slot Patroni uses for a member
// (slot_name_from_member_name).
func slotName(member string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(member) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '_':
			b.WriteRune(r)
		case r == '-' || r == '.' || r == ' ':
			b.WriteByte('_')
		default:
			fmt.Fprintf(&b, "u%04d", r)
		}
	}
	s := b.String()
	return s[:min(len(s), 63)]
}

func replicationPolicy(c *spec.Cluster) (ReplicationPolicy, error) {
	params, err := render.ClusterParameters(c)
	if err != nil {
		return ReplicationPolicy{}, err
	}
	p := ReplicationPolicy{
		WALLimit: params["max_slot_wal_keep_size"], SlotTTL: c.Patroni.MemberSlotsTTL,
		ROMaxLag: c.Replication.ROMaxLag, HasArchive: c.HasArchive(), SyncMode: c.Replication.SynchronousMode,
	}
	if p.HasArchive {
		p.ArchiveQueue = c.Backup.PushQueueMax
	}
	p.Budget, err = render.BudgetWAL(c)
	return p, err
}

// replicationState reads every database server and compares the policy of c
// with what is there.
func (s *Server) replicationState(ctx context.Context, c *spec.Cluster) (*ReplicationView, error) {
	pol, err := replicationPolicy(c)
	if err != nil {
		return nil, err
	}
	v := &ReplicationView{Policy: pol, Servers: []ReplicationServer{}, Findings: []spec.Finding{}}
	for _, f := range c.Validate() {
		if strings.HasPrefix(f.Rule, "replication.") || f.Rule == "repo.count" || (f.Rule == "patroni" && strings.Contains(f.Message, "weak_network")) {
			v.Findings = append(v.Findings, f)
		}
	}
	add := func(sev spec.Severity, rule, format string, a ...any) {
		v.Findings = append(v.Findings, spec.Finding{Severity: sev, Rule: rule, Message: fmt.Sprintf(format, a...)})
	}
	if pol.Budget.Peak < 0 {
		add(spec.Blocker, "wal.limit", "the WAL limit is off (-1): one replica that stays away fills the disk of the primary")
	}
	dbs := c.With(spec.RoleDB)
	reports := make([]*agent.WALReport, len(dbs))
	errs := make([]error, len(dbs))
	members := map[string]patroni.Member{}
	if s.Connect == nil {
		return nil, errors.New("agent connections are not configured")
	}
	conn, secrets, err := s.connect(ctx, c)
	if err != nil {
		return nil, err
	}
	var wg sync.WaitGroup
	for i, sv := range dbs {
		n, ok := conn.Nodes[sv.Name].(walNode)
		if !ok {
			errs[i] = errors.New("the agent on this server is too old for WAL reports")
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			reports[i], errs[i] = n.WAL(cctx)
		}()
	}
	if cl, err := s.executor(c, c, pgconfig.Plan{}, conn, secrets, nil).State(ctx); err == nil {
		for _, m := range cl.Members {
			members[m.Name] = m
			if m.IsLeader() {
				v.Primary = m.Name
			}
		}
	}
	wg.Wait()

	replicas := map[string]agent.ReplicaWAL{}
	watched := false
	for i, sv := range dbs {
		if r := reports[i]; sv.Name == v.Primary && r != nil && r.Replicas != nil {
			watched = true
			v.Rate, v.PeakRate = r.Replicas.RateBytes, r.Replicas.PeakRate
			for _, x := range r.Replicas.Replicas {
				replicas[x.Slot] = x
			}
		}
	}
	for i, sv := range dbs {
		x := ReplicationServer{Name: sv.Name, WeakNetwork: sv.WeakNetwork, Etcd: sv.Has(spec.RoleEtcd)}
		m, listed := members[sv.Name]
		if listed {
			x.Role, x.State = m.Role, m.State
		}
		if r := reports[i]; r != nil && errs[i] == nil {
			x.Disk, x.WALBytes = r.Disk, r.WALBytes
			if r.Location.InData && r.Location.OtherDisk {
				add(spec.Warning, "wal.location", "%s keeps its WAL on the data disk, and the WAL disk is unused: move it under Activity, WAL and disk", sv.Name)
			}
			// A server that never becomes primary keeps no WAL for others.
			if r.Disk != nil && pol.Budget.Peak >= 0 && (sv.Promotable() || sv.Name == v.Primary) {
				free := int64(r.Disk.AvailBytes) + r.WALBytes - pol.Budget.Peak
				x.FreeAtLimit = &free
				// The disk guard engages at 90% full.
				reserve := int64(r.Disk.SizeBytes / 10)
				switch {
				case free < 0:
					add(spec.Blocker, "wal.disk", "%s: pg_wal can grow to %s, but its disk only has room for %s: lower the WAL limit to %s or less",
						sv.Name, tune.HumanBytes(pol.Budget.Peak), tune.HumanBytes(int64(r.Disk.AvailBytes)+r.WALBytes), suggestLimit(pol.Budget, free-reserve))
				case free < reserve:
					add(spec.Warning, "wal.disk", "%s: at the WAL limit its disk would be over 90%% full; %s or less leaves room", sv.Name, suggestLimit(pol.Budget, free-reserve))
				}
			}
		} else if errs[i] != nil {
			x.Error = errs[i].Error()
			add(spec.Warning, "wal.disk", "%s does not answer: its disk could not be compared with the WAL limit", sv.Name)
		}
		if rep, ok := replicas[slotName(sv.Name)]; ok && sv.Name != v.Primary {
			x.Replica = &rep
		}
		x.Status, x.Detail = replicaStatus(x, sv.Name == v.Primary, listed && m.Up(), watched, pol.HasArchive)
		v.Servers = append(v.Servers, x)
	}
	return v, nil
}

// suggestLimit is the largest round limit that brings the peak down by -short.
func suggestLimit(b render.WALBudget, short int64) string {
	gb := (max(b.SlotLimit, b.WALKeep, b.ArchiveQueue) + short) >> 30
	if gb < 1 {
		return "1GB"
	}
	return fmt.Sprintf("%dGB", gb)
}

func replicaStatus(x ReplicationServer, primary, up, watched, archive bool) (status, detail string) {
	switch r := x.Replica; {
	case primary:
		return "primary", "accepts writes"
	case !watched:
		return "unknown", "the primary has not reported its replicas yet"
	case r == nil:
		return "away", "the primary keeps no WAL for it"
	case r.Streaming:
		return "streaming", tune.HumanBytes(r.BehindBytes) + " behind"
	case !r.Streamable && archive:
		return "needs-archive", "the primary no longer has the WAL it needs; it catches up from the backup repository once it can reach it"
	case !r.Streamable:
		return "needs-rebuild", "the primary no longer has the WAL it needs and there is no backup repository: rebuild it with Reinit"
	case up:
		return "catching-up", tune.HumanBytes(r.BehindBytes) + " behind, not streaming yet"
	default:
		return "away", tune.HumanBytes(r.BehindBytes) + " behind; it continues where it stopped when it returns"
	}
}

// applyReplicationChange returns a copy of c with the change.
func applyReplicationChange(text string, ch ReplicationChange) (old, cur *spec.Cluster, err error) {
	if old, _, err = parseSpec(strings.NewReader(text)); err != nil {
		return nil, nil, err
	}
	if cur, _, err = parseSpec(strings.NewReader(text)); err != nil {
		return nil, nil, err
	}
	size := func(name string, v *string) (string, error) {
		n, err := render.ParseSize(*v)
		if err != nil {
			return "", fmt.Errorf("%s: %w", name, err)
		}
		if n <= 0 {
			return "", fmt.Errorf("%s must be larger than zero", name)
		}
		return tune.FormatBytes(n), nil
	}
	if ch.WALLimit != nil {
		v, err := size("wal_limit", ch.WALLimit)
		if err != nil {
			return nil, nil, err
		}
		if cur.Parameters == nil {
			cur.Parameters = map[string]string{}
		}
		cur.Parameters["max_slot_wal_keep_size"] = v
	}
	if ch.ROMaxLag != nil {
		if cur.Replication.ROMaxLag, err = size("ro_max_lag", ch.ROMaxLag); err != nil {
			return nil, nil, err
		}
	}
	if ch.ArchiveQueue != nil {
		v, err := size("archive_queue", ch.ArchiveQueue)
		if err != nil {
			return nil, nil, err
		}
		cur.Backup.PushQueueMax = strings.Replace(v, "B", "iB", 1) // pgBackRest spells it GiB
	}
	if ch.SlotTTL != nil {
		cur.Patroni.MemberSlotsTTL = strings.TrimSpace(*ch.SlotTTL)
	}
	for name, weak := range ch.Weak {
		found := false
		for i := range cur.Servers {
			if cur.Servers[i].Name == name {
				cur.Servers[i].WeakNetwork, found = weak, true
			}
		}
		if !found {
			return nil, nil, fmt.Errorf("no server %q", name)
		}
	}
	return old, cur, nil
}

// getReplication shows the policy, every replica and whether the WAL limit fits.
func (s *Server) getReplication(w http.ResponseWriter, r *http.Request) {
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
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	v, err := s.replicationState(ctx, c)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	v.Version = row.Version
	writeJSON(w, http.StatusOK, v)
}

// putReplication checks a policy change against the live disks and, unless
// dry_run=1, stores it as a new version and applies it as a job.
func (s *Server) putReplication(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	dry := r.URL.Query().Get("dry_run") == "1"
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" && !dry {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	var ch ReplicationChange
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&ch); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	row, err := s.Store.GetCluster(r.Context(), name)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	base := row.Version
	if h := strings.Trim(r.Header.Get("If-Match"), `"`); h != "" || !dry {
		if base, err = strconv.Atoi(h); err != nil {
			writeErr(w, http.StatusPreconditionRequired, errors.New("If-Match with the base version is required"))
			return
		}
	}
	if base != row.Version {
		writeErr(w, http.StatusConflict, fmt.Errorf("base version %d is stale; the current version is %d", base, row.Version))
		return
	}
	old, cur, err := applyReplicationChange(row.Spec, ch)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	view, err := s.replicationState(ctx, cur)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	view.Version = row.Version
	plan := pgconfig.Diff(old, cur, s.Catalogs[cur.PGMajor])
	rep := s.report(r.Context(), cur)
	blocked := rep.Blocked || plan.Blocked()
	if ch.WALLimit != nil || ch.ArchiveQueue != nil {
		// A limit that already does not fit must not stop other changes.
		blocked = blocked || spec.Blocked(view.Findings)
	}
	if dry || blocked {
		code := http.StatusOK
		if !dry {
			code = http.StatusUnprocessableEntity
		}
		out := map[string]any{"blocked": blocked, "view": view, "changes": plan.Changes, "report": rep}
		if !dry {
			out["error"] = "the change does not fit this cluster: " + replicationBlocker(view.Findings, rep, plan)
		}
		writeJSON(w, code, out)
		return
	}
	text, err := yaml.Marshal(cur)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	prevText, _ := yaml.Marshal(old)
	if string(text) == string(prevText) {
		writeErr(w, http.StatusBadRequest, errors.New("nothing changes"))
		return
	}
	conn, secrets, err := s.connect(r.Context(), cur)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if s.jobs.busy(name) {
		writeErr(w, http.StatusConflict, errBusy{})
		return
	}
	ex := s.executor(old, cur, plan, conn, secrets, nil)
	if _, err := ex.State(ctx); err != nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("nothing was changed: %w", err))
		return
	}
	who, version := actor(r), 0
	s.startJobStoring(w, r, "replication", name, reason, func(ctx context.Context) (int, error) {
		var err error
		version, err = s.Store.PutCluster(ctx, name, string(text), base, who, reason)
		return version, err
	}, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		if err := s.finishRotations(ctx, old, conn, jobAhead{}, secrets, emit); err != nil {
			return "", err
		}
		ex := s.executor(old, cur, plan, conn, secrets, emit)
		ro := &orchestrator.Rollout{Cluster: cur, Previous: old, Nodes: conn.Nodes, Probe: conn.Probe, Secrets: secrets,
			Options: s.ApplyOptions, HTTP: conn.HTTP, Patroni: ex.Patroni, Kept: ex.Kept, OnEvent: emit}
		if err := s.rememberUnfinished(ctx, ro); err != nil {
			return "", err
		}
		var late error
		if len(plan.Changes) > 0 {
			// The limit goes first: it protects the primary's disk even when
			// the replica that needs it does not answer.
			if err := ex.Apply(ctx); errors.Is(err, pgconfig.ErrIncomplete) {
				late = err
			} else if err != nil {
				return "", err
			}
		}
		left, err := ro.RunReplication(ctx)
		if left == nil {
			left = map[string]orchestrator.Left{}
		}
		maps.Copy(left, ex.Left)
		err = errors.Join(err, s.keepLateSettings(ctx, cur, version, base, left, emit))
		err = errors.Join(late, err)
		noteStored(ctx, name, base, version)
		return view.Primary, err
	})
}

func replicationBlocker(fs []spec.Finding, rep ValidationReport, plan pgconfig.Plan) string {
	for _, f := range append(append([]spec.Finding{}, fs...), rep.Findings...) {
		if f.Severity == spec.Blocker {
			return f.Message
		}
	}
	for _, p := range rep.Params {
		if p.Level == tune.Blocker {
			return p.Param + ": " + p.Message
		}
	}
	sort.Strings(plan.Problems)
	return strings.Join(plan.Problems, "; ")
}
