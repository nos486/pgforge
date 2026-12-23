package controller

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/pgobjects"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/scram"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// Users, databases and extensions (plan §7.3 Extensions page, wizard step 8):
// declared in the spec, created on the primary by Apply or Sync, compared
// with the live instance; drops are separate, confirmed operations.

type objectsNode interface {
	Objects(ctx context.Context) (*agent.PGObjects, error)
	ApplyObjects(ctx context.Context, ops []agent.ObjectOp) error
	ExtensionDependents(ctx context.Context, db, name string) (*agent.ExtensionDeps, error)
}

// primaryNode finds the Patroni leader and its agent.
func (s *Server) primaryNode(ctx context.Context, c *spec.Cluster) (string, orchestrator.Node, map[string]string, error) {
	if s.Connect == nil {
		return "", nil, nil, errors.New("agent connections are not configured")
	}
	conn, secrets, err := s.connect(ctx, c)
	if err != nil {
		return "", nil, nil, err
	}
	name, err := s.executor(c, c, pgconfig.Plan{}, conn, secrets, nil).Leader(ctx)
	if err != nil {
		return "", nil, nil, err
	}
	n, ok := conn.Nodes[name]
	if !ok {
		return "", nil, nil, fmt.Errorf("no agent for the primary %s", name)
	}
	return name, n, secrets, nil
}

// primaryObjects is primaryNode for database, role and extension work.
func (s *Server) primaryObjects(ctx context.Context, c *spec.Cluster) (string, objectsNode, map[string]string, error) {
	name, node, secrets, err := s.primaryNode(ctx, c)
	if err != nil {
		return "", nil, nil, err
	}
	n, ok := node.(objectsNode)
	if !ok {
		return "", nil, nil, fmt.Errorf("the agent of the primary %s cannot manage databases", name)
	}
	return name, n, secrets, nil
}

func (s *Server) currentSpec(r *http.Request) (*spec.Cluster, int, error) {
	row, err := s.Store.GetCluster(r.Context(), r.PathValue("name"))
	if err != nil {
		return nil, 0, err
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	return c, row.Version, err
}

func redact(ops []agent.ObjectOp) []agent.ObjectOp {
	out := make([]agent.ObjectOp, len(ops))
	for i, o := range ops {
		if o.Password != "" {
			o.Password = "(generated)"
		}
		out[i] = o
	}
	return out
}

// getObjects compares the declared users, databases and extensions with the primary.
func (s *Server) getObjects(w http.ResponseWriter, r *http.Request) {
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	primary, n, _, err := s.primaryObjects(r.Context(), c)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"version": version, "error": err.Error(), "items": []any{}, "ops": []any{}})
		return
	}
	live, err := n.Objects(r.Context())
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"version": version, "primary": primary, "error": err.Error(), "items": []any{}, "ops": []any{}})
		return
	}
	plan, err := pgobjects.Diff(c, live, nil)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"version": version, "primary": primary, "items": plan.Items, "ops": redact(plan.Ops),
		"databases": live.Databases, "roles": live.Roles, "available": live.Available, "known": spec.Extensions})
}

// syncObjects creates and aligns the declared objects on the primary. It
// generates the password of each new login user (secret user_<name>).
func (s *Server) syncObjects(ctx context.Context, c *spec.Cluster, emit func(orchestrator.Event)) error {
	if len(c.Users) == 0 && len(c.Databases) == 0 {
		return nil
	}
	var names []string
	for _, u := range c.Users {
		if !u.NoLogin {
			names = append(names, pgobjects.SecretName(u.Name))
		}
	}
	if err := s.Store.EnsureSecrets(ctx, c.Name, names); err != nil {
		return err
	}
	primary, n, secrets, err := s.primaryObjects(ctx, c)
	if err != nil {
		return err
	}
	live, err := n.Objects(ctx)
	if err != nil {
		return err
	}
	plan, err := pgobjects.Diff(c, live, func(u string) (string, error) { return scram.Verifier(secrets[pgobjects.SecretName(u)]) })
	if err != nil {
		return err
	}
	if len(plan.Ops) == 0 {
		emit(orchestrator.Event{Stage: "objects", Node: primary, Status: orchestrator.OK, Detail: "users, databases and extensions match the spec"})
		return nil
	}
	var desc []string
	for _, o := range plan.Ops {
		d := o.Op + " " + o.Name
		if o.Database != "" {
			d += " in " + o.Database
		}
		if o.Role != "" {
			d += " (" + o.Role + ")"
		}
		desc = append(desc, d)
	}
	emit(orchestrator.Event{Stage: "objects", Node: primary, Status: orchestrator.Started, Detail: strings.Join(desc, "; ")})
	if err := n.ApplyObjects(ctx, plan.Ops); err != nil {
		emit(orchestrator.Event{Stage: "objects", Node: primary, Status: orchestrator.Failed, Detail: err.Error()})
		return err
	}
	emit(orchestrator.Event{Stage: "objects", Node: primary, Status: orchestrator.OK, Detail: fmt.Sprintf("%d operations applied", len(plan.Ops))})
	return nil
}

// objectsSync runs syncObjects for the current version as a job.
func (s *Server) objectsSync(w http.ResponseWriter, r *http.Request) {
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	if rep := s.report(r.Context(), c); rep.Blocked {
		writeJSON(w, http.StatusUnprocessableEntity, rep)
		return
	}
	who, started := actor(r), time.Now()
	s.startJob(w, r, "objects.sync", c.Name, version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		if err := s.syncObjects(ctx, c, emit); err != nil {
			return "", err
		}
		// A version that differs from the running one only in users,
		// databases and extensions is fully applied by this sync.
		if s.onlyObjectsPending(ctx, c, version) {
			a := store.Apply{Job: "objects-" + newID(), Cluster: c.Name, Version: version, Kind: "objects.sync", Actor: who, Reason: reason,
				Started: started, Finished: time.Now(), OK: true, Status: store.ReportSkipped}
			if err := s.Store.AddApply(ctx, a); err != nil {
				return "", err
			}
			emit(orchestrator.Event{Stage: "applied", Status: orchestrator.OK, Detail: fmt.Sprintf("version %d changed only users, databases or extensions, so it is fully applied now", version)})
		}
		return "", nil
	})
}

// onlyObjectsPending reports whether the newest rolled-out version and
// version write the same files on every server, so nothing but the declared
// objects separates them.
func (s *Server) onlyObjectsPending(ctx context.Context, c *spec.Cluster, version int) bool {
	applied, err := s.appliedVersion(ctx, c.Name)
	if err != nil || applied == 0 || applied >= version {
		return false
	}
	if l, err := s.late(ctx, c.Name); err != nil || l != nil {
		return false // some servers still wait for the running version
	}
	pv, err := s.Store.GetVersion(ctx, c.Name, applied)
	if err != nil {
		return false
	}
	prev, _, err := parseSpec(strings.NewReader(pv.Spec))
	if err != nil {
		return false
	}
	was, err := render.Cluster(prev)
	if err != nil {
		return false
	}
	now, err := render.Cluster(c)
	if err != nil || len(was) != len(now) {
		return false
	}
	for name, fs := range now {
		old, ok := was[name]
		if !ok || len(old) != len(fs) {
			return false
		}
		for i := range fs {
			if fs[i].Path != old[i].Path || fs[i].Mode != old[i].Mode || fs[i].UID != old[i].UID || fs[i].GID != old[i].GID || !bytes.Equal(fs[i].Content, old[i].Content) {
				return false
			}
		}
	}
	return true
}

// objectsDrop drops one unmanaged role, database or extension: the body
// must repeat the name in "confirm".
func (s *Server) objectsDrop(w http.ResponseWriter, r *http.Request) {
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	var req struct {
		Kind     string `json:"kind"`
		Name     string `json:"name"`
		Database string `json:"database"`
		Cascade  bool   `json:"cascade"`
		Confirm  string `json:"confirm"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if reason == "" || req.Confirm != req.Name || req.Name == "" {
		writeErr(w, http.StatusBadRequest, errors.New("a reason and confirm (the object's name typed again) are required"))
		return
	}
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	op := agent.ObjectOp{Name: req.Name, Database: req.Database, Cascade: req.Cascade}
	switch req.Kind {
	case "user":
		op.Op = "drop_role"
		for _, u := range c.Users {
			if u.Name == req.Name {
				writeErr(w, http.StatusConflict, errors.New("the user is in the spec: remove it there first"))
				return
			}
		}
	case "database":
		op.Op = "drop_database"
		for _, d := range c.Databases {
			if d.Name == req.Name {
				writeErr(w, http.StatusConflict, errors.New("the database is in the spec: remove it there first"))
				return
			}
		}
	case "extension":
		op.Op = "drop_extension"
		for _, d := range c.Databases {
			if d.Name == req.Database && slices.Contains(d.Extensions, req.Name) {
				writeErr(w, http.StatusConflict, errors.New("the extension is in the spec: remove it there first"))
				return
			}
		}
	default:
		writeErr(w, http.StatusBadRequest, errors.New("kind must be user, database or extension"))
		return
	}
	if _, _, err := agent.ObjectSQL(op); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	s.startJob(w, r, "objects.drop", c.Name, version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		return s.runObjectOps(ctx, c, emit, op)
	})
}

// extensionUpdate runs ALTER EXTENSION ... UPDATE on the primary, after the
// image (and its .so) is the same on every node (plan §7.2).
func (s *Server) extensionUpdate(w http.ResponseWriter, r *http.Request) {
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	var req struct {
		Database string `json:"database"`
		Name     string `json:"name"`
		Version  string `json:"version"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	op := agent.ObjectOp{Op: "update_extension", Name: req.Name, Database: req.Database, Version: req.Version}
	if _, _, err := agent.ObjectSQL(op); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	s.startJob(w, r, "extension.update", c.Name, version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		return s.runObjectOps(ctx, c, emit, op)
	})
}

func (s *Server) runObjectOps(ctx context.Context, c *spec.Cluster, emit func(orchestrator.Event), ops ...agent.ObjectOp) (string, error) {
	primary, n, _, err := s.primaryObjects(ctx, c)
	if err != nil {
		return "", err
	}
	for _, op := range ops {
		d := op.Op + " " + op.Name
		if op.Database != "" {
			d += " in " + op.Database
		}
		emit(orchestrator.Event{Stage: "objects", Node: primary, Status: orchestrator.Started, Detail: d})
		if err := n.ApplyObjects(ctx, []agent.ObjectOp{op}); err != nil {
			emit(orchestrator.Event{Stage: "objects", Node: primary, Status: orchestrator.Failed, Detail: err.Error()})
			return primary, err
		}
		emit(orchestrator.Event{Stage: "objects", Node: primary, Status: orchestrator.OK, Detail: d})
	}
	return primary, nil
}

// extensionDeps is the DROP EXTENSION dry run on the primary.
func (s *Server) extensionDeps(w http.ResponseWriter, r *http.Request) {
	c, _, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	_, n, _, err := s.primaryObjects(r.Context(), c)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	d, err := n.ExtensionDependents(r.Context(), r.URL.Query().Get("database"), r.URL.Query().Get("name"))
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	writeJSON(w, http.StatusOK, d)
}

// rotatePassword sets a new generated password for a declared login user
// and returns it once; the controller keeps it encrypted.
func (s *Server) rotatePassword(w http.ResponseWriter, r *http.Request) {
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	c, _, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	user := r.PathValue("user")
	i := slices.IndexFunc(c.Users, func(u spec.User) bool { return u.Name == user })
	if i < 0 || c.Users[i].NoLogin {
		writeErr(w, http.StatusNotFound, errors.New("no login user "+user+" in the spec"))
		return
	}
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	pw := base64.RawURLEncoding.EncodeToString(b)
	v, err := scram.Verifier(pw)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	_, n, _, err := s.primaryObjects(r.Context(), c)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	if err := n.ApplyObjects(r.Context(), []agent.ObjectOp{{Op: "set_password", Name: user, Password: v}}); err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	if err := s.Store.PutSecret(r.Context(), c.Name, pgobjects.SecretName(user), pw); err != nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("the password was changed but not stored: %w; rotate again", err))
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "user.password", c.Name+"/"+user, reason)
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]string{"user": user, "password": pw, "note": "shown once; the controller keeps it encrypted"})
}
