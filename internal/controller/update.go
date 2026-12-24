package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgfort/internal/agent"
	"github.com/nos486/pgfort/internal/extpkg"
	"github.com/nos486/pgfort/internal/orchestrator"
	"github.com/nos486/pgfort/internal/patroni"
	"github.com/nos486/pgfort/internal/registry"
	"github.com/nos486/pgfort/internal/render"
	"github.com/nos486/pgfort/internal/spec"
)

// Rolling image update (plan §11.22a, §13b.4): pin the cluster to the
// images of a pushed bundle (or of an earlier version, for a rollback) and
// roll them out node by node. ALTER EXTENSION ... UPDATE is a separate
// step after every node runs the new image, with a restore point first.

// UpdateRequest is the body of GET (as query) and POST /clusters/{name}/update.
type UpdateRequest struct {
	// Bundle is a pushed bundle whose images replace the running ones.
	Bundle string `json:"bundle,omitempty"`
	// ToVersion takes the images of an earlier version (rollback).
	ToVersion int `json:"to_version,omitempty"`
	// Resume finishes the last image update (after a failure).
	Resume bool `json:"resume,omitempty"`
	// AgentsOnly takes only the agent from the bundle: nothing else restarts.
	AgentsOnly bool `json:"agents_only,omitempty"`
	// AckCollation accepts a new base image (glibc/ICU) after planning the reindex.
	AckCollation bool  `json:"ack_collation,omitempty"`
	MaxLagBytes  int64 `json:"max_lag_bytes,omitempty"`
}

// ImageDiff is one image reference of the spec that changes.
type ImageDiff struct {
	Field string `json:"field"`
	From  string `json:"from"`
	To    string `json:"to"`
}

// UpdateCheck is one pre-check result: blocker, warning or ok.
type UpdateCheck struct {
	Level   string `json:"level"`
	Message string `json:"message"`
}

// UpdatePlan is what GET /clusters/{name}/update answers and a refused POST carries.
type UpdatePlan struct {
	Version     int                        `json:"version"`
	FromVersion int                        `json:"from_version,omitempty"`
	Images      []ImageDiff                `json:"images"`
	Changes     []orchestrator.ImageChange `json:"changes"`
	Steps       []string                   `json:"steps"`
	Checks      []UpdateCheck              `json:"checks"`
	Blocked     bool                       `json:"blocked"`
	Arch        string                     `json:"arch,omitempty"`

	before, after *spec.Cluster
	store         bool
	links         bool               // FromVersion counts as applied, and Version does when the job is done
	composed      *registry.Composed // the new image with the added extension packages
	on            *registry.PGImage  // the image it stands on
	keep          []keptLibrary      // libraries that the job adds to composed
}

func (p *UpdatePlan) check(level, f string, a ...any) {
	p.Checks = append(p.Checks, UpdateCheck{Level: level, Message: fmt.Sprintf(f, a...)})
	if level == "blocker" {
		p.Blocked = true
	}
}

// imageFields are the spec's image references (the registry address is not one).
func imageFields(im *spec.Images) []struct {
	name string
	ref  *string
} {
	return []struct {
		name string
		ref  *string
	}{
		{"postgres", &im.Postgres}, {"etcd", &im.Etcd}, {"haproxy", &im.HAProxy}, {"keepalived", &im.Keepalived},
		{"pgbouncer", &im.PgBouncer}, {"agent", &im.Agent}, {"node_exporter", &im.NodeExporter},
		{"postgres_exporter", &im.PostgresExporter}, {"pgbouncer_exporter", &im.PgBouncerExporter},
		{"loki", &im.Loki}, {"alloy", &im.Alloy}, {"minio", &im.MinIO},
	}
}

func cloneSpec(c *spec.Cluster) *spec.Cluster {
	b, _ := json.Marshal(c)
	var out spec.Cluster
	_ = json.Unmarshal(b, &out)
	return &out
}

func updateRequestFromQuery(r *http.Request) UpdateRequest {
	q := r.URL.Query()
	v, _ := strconv.Atoi(q.Get("to_version"))
	lag, _ := strconv.ParseInt(q.Get("max_lag_bytes"), 10, 64)
	return UpdateRequest{Bundle: q.Get("bundle"), ToVersion: v, Resume: q.Get("resume") == "1", AgentsOnly: q.Get("agents_only") == "1",
		AckCollation: q.Get("ack_collation") == "1", MaxLagBytes: lag}
}

// planUpdate works out the target version and runs the pre-checks.
func (s *Server) planUpdate(ctx context.Context, name string, req UpdateRequest) (*UpdatePlan, error) {
	row, err := s.Store.GetCluster(ctx, name)
	if err != nil {
		return nil, err
	}
	cur, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		return nil, err
	}
	p := &UpdatePlan{Version: row.Version, Images: []ImageDiff{}, Changes: []orchestrator.ImageChange{}, Checks: []UpdateCheck{}, Steps: []string{}}
	modes := 0
	for _, set := range []bool{req.Bundle != "", req.ToVersion > 0, req.Resume} {
		if set {
			modes++
		}
	}
	if modes != 1 {
		return nil, errors.New("give exactly one of bundle, to_version and resume")
	}
	if req.AgentsOnly && req.Bundle == "" {
		return nil, errors.New("agents_only needs a bundle")
	}
	newBase, baseKnown := "", false
	switch {
	case req.Bundle != "":
		if s.Bundles == nil {
			return nil, errors.New("bundle storage is not configured")
		}
		st, err := s.Bundles.load(req.Bundle)
		if err != nil {
			return nil, err
		}
		if st.Status != BundlePushed {
			p.check("blocker", "bundle %s is %s; verify it and push its images first", st.ID, st.Status)
		}
		p.before, p.after, p.store = cur, cloneSpec(cur), true
		if st.Manifest != nil {
			p.Arch = st.Manifest.Arch
			newBase, baseKnown = st.Manifest.Components["base_image"], true
			if maj := st.PostgresMajor(); maj == 0 {
				p.check("warning", "the bundle does not say which PostgreSQL release it carries")
			} else if maj != cur.PGMajor {
				p.check("blocker", "the bundle carries PostgreSQL %d and the cluster runs %d; a major upgrade is not a rolling update", maj, cur.PGMajor)
			}
		}
		used := map[string]bool{}
		for _, f := range imageFields(&p.after.Images) {
			repo, _, err := registry.SplitRef(*f.ref)
			if err != nil {
				continue
			}
			if req.AgentsOnly && f.name != "agent" {
				continue
			}
			for _, im := range st.Images {
				if im.Pushed != nil && im.Pushed.Repo == repo {
					*f.ref = im.Pushed.Ref()
					used[im.Ref] = true
				}
			}
		}
		if st.Status == BundlePushed {
			s.keepSameImages(ctx, p)
			s.carryPackages(ctx, p)
			s.keepTimescale(ctx, p)
		}
		for _, im := range st.Images {
			if !used[im.Ref] && !req.AgentsOnly {
				p.check("ok", "%s is not used by this cluster", im.Ref)
			}
		}
	case req.ToVersion > 0:
		ver, err := s.Store.GetVersion(ctx, name, req.ToVersion)
		if err != nil {
			return nil, err
		}
		old, _, err := parseSpec(strings.NewReader(ver.Spec))
		if err != nil {
			return nil, err
		}
		p.before, p.after, p.store = cur, cloneSpec(cur), true
		p.after.Images = old.Images
		// The controller talks to the agents: they stay at its version.
		p.after.Images.Agent = cur.Images.Agent
		s.keepUsedPackages(ctx, p)
		s.keepTimescale(ctx, p)
		newBase, baseKnown = s.baseImage(ctx, p.after.Images.Postgres)
	default:
		// Resume: some servers still run other images, those of the version that
		// counts as applied or of a later one that stopped on the way. When these
		// say nothing, they are those of the last version before this one with
		// other images.
		if p.before, p.FromVersion, err = s.updateFrom(ctx, cur, row.Version); err != nil {
			return nil, err
		}
		p.links = p.before != nil
		hist, err := s.Store.History(ctx, name)
		if err != nil {
			return nil, err
		}
		for _, h := range hist {
			if p.before != nil {
				break
			}
			if h.Version >= row.Version {
				continue
			}
			ver, err := s.Store.GetVersion(ctx, name, h.Version)
			if err != nil {
				return nil, err
			}
			old, _, err := parseSpec(strings.NewReader(ver.Spec))
			if err != nil {
				continue
			}
			if old.Images != cur.Images {
				p.before, p.FromVersion = old, h.Version
			}
		}
		if p.before == nil {
			return nil, errors.New("no earlier version with other images; nothing to resume")
		}
		p.after = cur
		newBase, baseKnown = s.baseImage(ctx, cur.Images.Postgres)
	}

	for i, f := range imageFields(&p.before.Images) {
		to := *imageFields(&p.after.Images)[i].ref
		if *f.ref != to {
			p.Images = append(p.Images, ImageDiff{Field: f.name, From: *f.ref, To: to})
		}
	}
	if len(p.Images) == 0 {
		p.check("blocker", "the cluster already runs these images")
		return p, nil
	}
	changes, err := orchestrator.DiffImages(p.before, p.after)
	if err != nil {
		p.check("blocker", "%v", err)
		return p, nil
	}
	if changes != nil {
		p.Changes = changes
	}
	if len(p.Changes) > 0 {
		p.Steps = orchestrator.UpdateSteps(p.after, p.Changes)
	} else if !orchestrator.AgentChanges(p.before, p.after) {
		p.check("ok", "no server uses the images that change: only the cluster's configuration names them")
	}
	if orchestrator.AgentChanges(p.before, p.after) {
		p.Steps = append([]string{"the PgFort agents, one server at a time; PostgreSQL keeps running, and an agent that does not start goes back to its previous image"}, p.Steps...)
	}

	if kept, err := s.keptServer(ctx, name); err != nil {
		return nil, err
	} else if kept != "" && len(p.Changes) > 0 {
		p.check("blocker", "%v", errKept(kept, "the images cannot change now"))
	}
	if p.before.Images.Postgres != p.after.Images.Postgres {
		oldBase, oldKnown := s.baseImage(ctx, p.before.Images.Postgres)
		if !oldKnown || !baseKnown {
			oldBase, newBase = "", ""
		}
		s.collationCheck(ctx, p, req.AckCollation, oldBase, newBase)
		s.localeCheck(ctx, p)
	}
	if rep := s.report(ctx, p.after); rep.Blocked {
		p.check("blocker", "the new version does not validate: %s", firstBlocker(rep))
	}
	s.liveUpdateChecks(ctx, p)
	return p, nil
}

// updateFrom is what a server can still run when an update to cur stopped: the
// applied version, with every image that only a later version has. That one
// stopped too: after an update and its roll back that both failed, the applied
// version and cur have the same images, and a server in between has others. The
// update leaves out what already runs the images of cur. It is nil when there is
// no such image, or when more than images differs.
func (s *Server) updateFrom(ctx context.Context, cur *spec.Cluster, version int) (*spec.Cluster, int, error) {
	applied, err := s.appliedVersion(ctx, cur.Name)
	if err != nil || applied == 0 || applied >= version {
		return nil, 0, err
	}
	v, err := s.Store.GetVersion(ctx, cur.Name, applied)
	if err != nil {
		return nil, 0, err
	}
	c, _, err := parseSpec(strings.NewReader(v.Spec))
	if err != nil || orchestrator.OnlyImagesDiffer(c, cur) != nil {
		return nil, 0, nil
	}
	hist, err := s.Store.History(ctx, cur.Name)
	if err != nil {
		return nil, 0, err
	}
	want := imageFields(&cur.Images)
	for _, h := range hist { // the newest first
		if h.Version >= version || h.Version <= applied {
			continue
		}
		v, err := s.Store.GetVersion(ctx, cur.Name, h.Version)
		if err != nil {
			return nil, 0, err
		}
		tried, _, err := parseSpec(strings.NewReader(v.Spec))
		if err != nil {
			continue
		}
		for i, f := range imageFields(&c.Images) {
			if had := *imageFields(&tried.Images)[i].ref; *f.ref == *want[i].ref {
				*f.ref = had
			}
		}
	}
	if c.Images == cur.Images {
		return nil, 0, nil
	}
	return c, applied, nil
}

// keepSameImages keeps the reference of every image that a bundle brings
// again unchanged: another name for the running image would restart the
// service, and switch the cluster over, for nothing. The registry says that
// the two references are one image; the servers must confirm that they run it,
// because tags could move in older versions.
func (s *Server) keepSameImages(ctx context.Context, p *UpdatePlan) {
	if s.Bundles.Registry == nil || s.Connect == nil {
		return
	}
	var running []agent.RunningImage
	asked := false
	var same []string
	after := imageFields(&p.after.Images)
	for i, f := range imageFields(&p.before.Images) {
		if *f.ref == *after[i].ref {
			continue
		}
		_, digest, ok := strings.Cut(*after[i].ref, "@")
		old, err := s.Bundles.Registry.Open(ctx, *f.ref)
		if err != nil || !ok {
			continue
		}
		base := old
		if len(old.Packages) > 0 { // added extensions stand on the bundle's image
			if base, err = s.Bundles.Registry.Open(ctx, old.BaseRef()); err != nil {
				continue
			}
		}
		if base.Digest != digest {
			continue
		}
		if !asked {
			asked = true
			if running, err = s.allRunning(ctx, p.before); err != nil {
				return
			}
		}
		runs := true
		for _, r := range running {
			if repo, _, err := registry.SplitRef(r.Ref); err == nil && repo == old.Repo && r.ID != old.Digest && r.ID != old.ConfigDigest() {
				runs = false
			}
		}
		if runs {
			*after[i].ref = *f.ref
			same = append(same, f.name)
		}
	}
	if len(same) > 0 {
		p.check("ok", "already the bundle's image, stays running: %s", strings.Join(same, ", "))
	}
}

// allRunning lists the containers of every server; an error when one server
// does not say.
func (s *Server) allRunning(ctx context.Context, c *spec.Cluster) ([]agent.RunningImage, error) {
	conn, err := s.Connect(c)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var out []agent.RunningImage
	for _, sv := range c.Servers {
		l, ok := conn.Nodes[sv.Name].(runningLister)
		if !ok {
			return nil, fmt.Errorf("the agent on %s cannot report images", sv.Name)
		}
		r, err := l.RunningImages(ctx)
		if err != nil {
			return nil, err
		}
		out = append(out, r...)
	}
	return out, nil
}

func firstBlocker(rep ValidationReport) string {
	for _, f := range rep.Findings {
		if f.Severity == spec.Blocker {
			return f.Message
		}
	}
	for _, i := range rep.Params {
		return i.Param + ": " + i.Message
	}
	return "blocked"
}

// baseImage is the base image of the bundle that supplied ref.
func (s *Server) baseImage(ctx context.Context, ref string) (string, bool) {
	if s.Bundles == nil {
		return "", false
	}
	if s.Bundles.Registry != nil {
		// An image with added extension packages stands on a bundle's image.
		if im, err := s.Bundles.Registry.Open(ctx, ref); err == nil {
			ref = im.BaseRef()
		}
	}
	return s.Bundles.BaseImageOf(ref)
}

// liveUpdateChecks asks the nodes: architecture and the latest backup.
// Cluster health and lag are checked again when the job starts.
func (s *Server) liveUpdateChecks(ctx context.Context, p *UpdatePlan) {
	if s.Connect == nil {
		p.check("warning", "agent connections are not configured; nodes are checked when the update starts")
		return
	}
	conn, err := s.Connect(p.after)
	if err != nil {
		p.check("warning", "cannot reach the agents: %v", err)
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for _, sv := range p.after.Servers {
		n := conn.Nodes[sv.Name]
		if n == nil {
			continue
		}
		f, err := n.Facts(ctx)
		switch {
		case err != nil:
			p.check("blocker", "the agent on %s does not answer: %v", sv.Name, err)
		case p.Arch != "" && f.Arch != "" && f.Arch != p.Arch:
			p.check("blocker", "%s is %s; the bundle is built for %s", sv.Name, f.Arch, p.Arch)
		}
	}
	if !p.Blocked {
		if busy, err := s.minorUpdate(p.before, p.after, conn, nil, orchestrator.UpdateOptions{}).Busy(ctx); err == nil && busy != "" {
			p.check("blocker", "a restart would cut this: %s; start the update after it", busy)
		}
	}
	repos := p.after.With(spec.RoleRepo)
	if len(repos) == 0 {
		p.check("warning", "no backup repository: there is no backup to fall back on")
		return
	}
	n := conn.Nodes[repos[0].Name]
	if n == nil {
		return
	}
	raw, err := n.BackupInfo(ctx)
	if err != nil {
		p.check("warning", "cannot read the backup repository: %v", err)
		return
	}
	last := lastBackup(raw)
	switch {
	case last.IsZero():
		p.check("warning", "no backup in the repository; take a full backup before the update")
	case time.Since(last) > 26*time.Hour:
		p.check("warning", "the latest backup finished %s ago; take one before the update", time.Since(last).Round(time.Hour))
	default:
		p.check("ok", "latest backup finished %s ago", time.Since(last).Round(time.Minute))
	}
}

// lastBackup reads the newest backup stop time from `pgbackrest info --output=json`.
func lastBackup(raw json.RawMessage) time.Time {
	var info []struct {
		Backup []struct {
			Timestamp struct {
				Stop int64 `json:"stop"`
			} `json:"timestamp"`
		} `json:"backup"`
	}
	var t int64
	if json.Unmarshal(raw, &info) == nil {
		for _, st := range info {
			for _, b := range st.Backup {
				t = max(t, b.Timestamp.Stop)
			}
		}
	}
	if t == 0 {
		return time.Time{}
	}
	return time.Unix(t, 0)
}

func (s *Server) updatePlan(w http.ResponseWriter, r *http.Request) {
	p, err := s.planUpdate(r.Context(), r.PathValue("name"), updateRequestFromQuery(r))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

// startUpdate runs the rolling update as a job. The job stores the target
// version (not for resume) once every server has its images.
func (s *Server) startUpdate(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	var req UpdateRequest
	if err := decodeBody(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if s.Connect == nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("agent connections are not configured"))
		return
	}
	if s.jobs.busy(name) {
		writeJSON(w, http.StatusConflict, map[string]string{"error": errBusy{}.Error()})
		return
	}
	p, err := s.planUpdate(r.Context(), name, req)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	if p.Blocked {
		writeJSON(w, http.StatusUnprocessableEntity, p)
		return
	}
	conn, secrets, err := s.connect(r.Context(), p.after)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	who := actor(r)
	s.startJob(w, r, "image-update", name, p.Version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		return s.runUpdate(ctx, name, p, req, conn, secrets, who, reason, emit)
	})
}

// runUpdate prepares everything the update needs before it stores the new
// version: until then the servers run what the stored version says, however long
// the images take, and a failure leaves nothing to undo.
func (s *Server) runUpdate(ctx context.Context, name string, p *UpdatePlan, req UpdateRequest, conn *orchestrator.Conn, secrets map[string]string, who, reason string, emit func(orchestrator.Event)) (string, error) {
	before, version := p.before, p.Version
	opt := orchestrator.UpdateOptions{MaxLagBytes: req.MaxLagBytes, Arch: p.Arch}
	store := func(c *spec.Cluster, why string) error {
		text, err := yaml.Marshal(c)
		if err != nil {
			return err
		}
		v, err := s.Store.PutCluster(ctx, name, string(text), version, who, why)
		if err != nil {
			return fmt.Errorf("the cluster's configuration changed meanwhile; plan the update again: %w", err)
		}
		noteStored(ctx, name, version, v)
		version = v
		emit(orchestrator.Event{Stage: "version", Status: orchestrator.OK, Detail: "version " + strconv.Itoa(v) + " is stored"})
		return nil
	}
	run := func(u *orchestrator.MinorUpdate) (string, error) {
		rep := u.Run(ctx)
		if rep.Error != "" {
			return rep.Primary, errors.New(rep.Error + " (version " + strconv.Itoa(version) + " is stored; the services updated so far run the new images: fix the cause and resume, or roll back to the previous version, whose images are still on every node)")
		}
		return rep.Primary, nil
	}
	prepare := func(u *orchestrator.MinorUpdate) error {
		u.OnEvent = emit
		next := jobAhead{}
		if len(p.Changes) > 0 { // its last step writes every file
			next.version = version
		}
		if err := s.settle(ctx, u.Rollout, conn, next, emit); err != nil {
			return err
		}
		return u.Prepare(ctx)
	}
	changed := "no server was changed"
	if p.store && orchestrator.AgentChanges(before, p.after) && len(p.Changes) > 0 {
		// The agents go first, as a version of their own: the new ones pull
		// images over a slow link for as long as it takes.
		agents := cloneSpec(before)
		agents.Images.Agent = p.after.Images.Agent
		u := s.minorUpdate(before, agents, conn, secrets, opt)
		if err := prepare(u); err != nil {
			return "", fmt.Errorf("%s: %w", changed, err)
		}
		if err := store(agents, reason+" (agents)"); err != nil {
			return "", err
		}
		if primary, err := run(u); err != nil {
			return primary, err
		}
		before, changed = agents, "only the agents were updated"
	}
	if err := s.putImage(ctx, p, emit); err != nil {
		return "", fmt.Errorf("%s: the image with the added extensions: %w", changed, err)
	}
	if len(p.Changes) == 0 && !orchestrator.AgentChanges(before, p.after) {
		return "", store(p.after, reason) // no server uses the images that change
	}
	u := s.minorUpdate(before, p.after, conn, secrets, opt)
	if err := prepare(u); err != nil {
		return "", fmt.Errorf("%s: %w", changed, err)
	}
	if p.composed != nil {
		// The packages were tried on the old image: try them on the new one
		// before a node runs it.
		if err := s.tryPackages(ctx, p.after, conn, secrets, p.composed.Packages, emit); err != nil {
			return "", fmt.Errorf("%s: %w", changed, err)
		}
	}
	if p.store {
		if err := store(p.after, reason); err != nil {
			return "", fmt.Errorf("%s: %w", changed, err)
		}
	}
	primary, err := run(u)
	if err == nil {
		if p.links {
			noteStored(ctx, name, p.FromVersion, version)
		}
		s.reportCollations(ctx, p, emit)
	}
	return primary, err
}

// minorUpdate prepares the rolling update between two versions.
func (s *Server) minorUpdate(before, after *spec.Cluster, conn *orchestrator.Conn, secrets map[string]string, opt orchestrator.UpdateOptions) *orchestrator.MinorUpdate {
	ro := &orchestrator.Rollout{Cluster: after, Previous: before, Nodes: conn.Nodes, Probe: conn.Probe, Secrets: secrets,
		Options: s.ApplyOptions, HTTP: conn.HTTP, Patroni: conn.Patroni, Certs: conn.Certs}
	ro.Kept, _ = s.keptServer(context.Background(), after.Name) // settle asks again and reports the error
	if ro.Patroni == nil && conn.HTTP != nil {
		ro.Patroni = &patroni.Client{HTTP: conn.HTTP, Username: "patroni", Password: secrets["patroni_rest"]}
	}
	return &orchestrator.MinorUpdate{Rollout: ro, Update: opt}
}

// ServiceImage is one compose project on one server: the images the spec
// wants and the ones its containers run.
type ServiceImage struct {
	Server  string   `json:"server"`
	Project string   `json:"project"`
	Want    []string `json:"want"`
	Running []string `json:"running,omitempty"`
	State   string   `json:"state"` // current | outdated | stopped | unknown
	Error   string   `json:"error,omitempty"`
}

// updateStatus shows which service on which node runs an older image (plan §13b.4).
func (s *Server) updateStatus(w http.ResponseWriter, r *http.Request) {
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	out, err := s.serviceImages(r.Context(), c)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"version": version, "services": out})
}

type runningLister interface {
	RunningImages(ctx context.Context) ([]agent.RunningImage, error)
}

func (s *Server) serviceImages(ctx context.Context, c *spec.Cluster) ([]ServiceImage, error) {
	files, err := render.Cluster(c)
	if err != nil {
		return nil, err
	}
	var conn *orchestrator.Conn
	if s.Connect != nil {
		conn, _ = s.Connect(c)
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	type answer struct {
		images []agent.RunningImage
		err    error
	}
	answers := make([]answer, len(c.Servers))
	var wg sync.WaitGroup
	for i, sv := range c.Servers {
		if conn == nil {
			answers[i].err = errors.New("agent connections are not configured")
			continue
		}
		l, ok := conn.Nodes[sv.Name].(runningLister)
		if !ok {
			answers[i].err = errors.New("the agent cannot report images; upgrade it")
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			answers[i].images, answers[i].err = l.RunningImages(ctx)
		}()
	}
	wg.Wait()
	out := []ServiceImage{}
	for i, sv := range c.Servers {
		running, rerr := answers[i].images, answers[i].err
		for _, f := range files[sv.Name] {
			project, ok := strings.CutSuffix(strings.TrimPrefix(f.Path, "/app/"), "/docker-compose.yml")
			if !ok || project != agent.AgentProject && !agent.ManagedProject(project) {
				continue
			}
			si := ServiceImage{Server: sv.Name, Project: project, Want: composeImageRefs(f.Content), State: "unknown"}
			if rerr != nil {
				si.Error = rerr.Error()
				out = append(out, si)
				continue
			}
			si.State = "stopped"
			if project == agent.AgentProject {
				si.State, si.Error = "unknown", "the agent is too old to report its own image"
			}
			for _, ri := range running {
				if ri.Project != project {
					continue
				}
				si.Running, si.Error = append(si.Running, ri.Ref), ""
				if si.State == "outdated" {
					continue
				}
				switch {
				case ri.State != "running":
					si.State = "stopped"
				case contains(si.Want, ri.Ref):
					si.State = "current"
				default:
					si.State = "outdated"
				}
			}
			out = append(out, si)
		}
	}
	return out, nil
}

func contains(l []string, v string) bool {
	for _, x := range l {
		if x == v {
			return true
		}
	}
	return false
}

// composeImageRefs reads the image: lines of a compose file.
func composeImageRefs(b []byte) []string {
	set := map[string]bool{}
	for _, line := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), "image:"); ok {
			set[strings.Trim(strings.TrimSpace(v), `"'`)] = true
		}
	}
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// PendingExtension is an installed extension whose default version is newer.
type PendingExtension struct {
	Database       string `json:"database"`
	Name           string `json:"name"`
	Version        string `json:"version"`
	DefaultVersion string `json:"default_version"`
}

// newerVersion reports whether the image has a newer version than the database.
// After an image rollback it can have an older one, which is no update.
func newerVersion(e agent.PGExtension) bool {
	return e.DefaultVersion != "" && extpkg.CompareVersions(e.DefaultVersion, e.Version) > 0
}

func (s *Server) pendingExtensions(ctx context.Context, c *spec.Cluster) (string, objectsNode, []PendingExtension, *agent.PGObjects, error) {
	primary, n, _, err := s.primaryObjects(ctx, c)
	if err != nil {
		return "", nil, nil, nil, err
	}
	objs, err := n.Objects(ctx)
	if err != nil {
		return primary, nil, nil, nil, err
	}
	out := []PendingExtension{}
	for _, db := range objs.Databases {
		for _, e := range db.Extensions {
			if newerVersion(e) {
				out = append(out, PendingExtension{Database: db.Name, Name: e.Name, Version: e.Version, DefaultVersion: e.DefaultVersion})
			}
		}
	}
	return primary, n, out, objs, nil
}

// extensionStatus lists the extension updates waiting after an image update
// and whether every database server already runs the image.
func (s *Server) extensionStatus(w http.ResponseWriter, r *http.Request) {
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	out := map[string]any{"version": version, "pending": []PendingExtension{}}
	if msg := s.postgresNotUniform(r.Context(), c); msg != "" {
		out["not_ready"] = msg
	}
	primary, _, pending, objs, err := s.pendingExtensions(r.Context(), c)
	if err != nil {
		out["error"] = err.Error()
	} else {
		out["primary"], out["pending"], out["collations"] = primary, pending, collationChanges(objs)
	}
	writeJSON(w, http.StatusOK, out)
}

// postgresNotUniform explains why extension updates must wait: a database
// server that does not run the spec's PostgreSQL image ("" when all do).
func (s *Server) postgresNotUniform(ctx context.Context, c *spec.Cluster) string {
	svc, err := s.serviceImages(ctx, c)
	if err != nil {
		return err.Error()
	}
	var bad []string
	for _, si := range svc {
		if si.Project != "postgres" || si.State == "current" {
			continue
		}
		if si.State == "unknown" {
			continue // an old agent; the update job checked the image itself
		}
		bad = append(bad, si.Server+" ("+si.State+")")
	}
	if len(bad) > 0 {
		return "every database server must run the new image first: " + strings.Join(bad, ", ")
	}
	return ""
}

// ExtensionUpdateRequest is the body of POST /clusters/{name}/update/extensions.
type ExtensionUpdateRequest struct {
	// RestorePoint names the restore point created first (default: generated).
	RestorePoint string `json:"restore_point,omitempty"`
	// Only limits the update to these extensions (default: every pending one).
	Only []struct {
		Database string `json:"database"`
		Name     string `json:"name"`
	} `json:"only,omitempty"`
}

// updateExtensions is the point of no return (plan §11.22a step 5-6): once
// every node runs the new image, a restore point is created and every
// pending extension is updated on the primary. Extension downgrades
// (TimescaleDB) are not supported, so the images cannot be rolled back after.
func (s *Server) updateExtensions(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	var req ExtensionUpdateRequest
	if r.ContentLength != 0 {
		if err := decodeBody(w, r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
	}
	rp := req.RestorePoint
	if rp == "" {
		rp = "pgfort-before-extension-update-" + time.Now().UTC().Format("20060102-150405")
	}
	if _, err := (agent.PITRTarget{Type: agent.TargetName, Name: rp}).Validate(); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	if s.Connect == nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("agent connections are not configured"))
		return
	}
	if msg := s.postgresNotUniform(r.Context(), c); msg != "" {
		writeErr(w, http.StatusConflict, errors.New(msg))
		return
	}
	who := actor(r)
	s.startJob(w, r, "extension-update", c.Name, version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		ev := func(st orchestrator.Status, node, f string, a ...any) {
			emit(orchestrator.Event{Stage: "extensions", Node: node, Status: st, Detail: fmt.Sprintf(f, a...)})
		}
		primary, n, pending, _, err := s.pendingExtensions(ctx, c)
		if err != nil {
			ev(orchestrator.Failed, primary, "%v", err)
			return primary, err
		}
		var ops []agent.ObjectOp
		for _, p := range pending {
			if len(req.Only) > 0 {
				found := false
				for _, o := range req.Only {
					found = found || (o.Database == p.Database && o.Name == p.Name)
				}
				if !found {
					continue
				}
			}
			ops = append(ops, agent.ObjectOp{Op: "update_extension", Database: p.Database, Name: p.Name, Version: p.DefaultVersion})
		}
		if len(ops) == 0 {
			ev(orchestrator.Skipped, primary, "no extension has a newer version")
			return primary, nil
		}
		conn, err := s.Connect(c)
		if err != nil {
			return primary, err
		}
		ag, ok := conn.Nodes[primary].(pitrAgent)
		if !ok {
			ev(orchestrator.Failed, primary, "the primary's agent cannot create restore points; upgrade it")
			return primary, errors.New("no restore point: the primary's agent is too old")
		}
		lsn, err := s.makeRestorePoint(ctx, ag, c.Name, rp, who)
		if err != nil {
			ev(orchestrator.Failed, primary, "restore point: %v", err)
			return primary, err
		}
		ev(orchestrator.OK, primary, "restore point %s at %s; from here on the image update cannot be rolled back", rp, lsn)
		for _, op := range ops {
			ev(orchestrator.Started, primary, "ALTER EXTENSION %s UPDATE TO '%s' in %s", op.Name, op.Version, op.Database)
			if err := n.ApplyObjects(ctx, []agent.ObjectOp{op}); err != nil {
				ev(orchestrator.Failed, primary, "%s in %s: %v", op.Name, op.Database, err)
				return primary, err
			}
			ev(orchestrator.OK, primary, "%s %s in %s", op.Name, op.Version, op.Database)
		}
		return primary, nil
	})
}
