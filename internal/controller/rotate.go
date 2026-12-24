package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/nos486/pgfort/internal/agent"
	"github.com/nos486/pgfort/internal/dialer"
	"github.com/nos486/pgfort/internal/orchestrator"
	"github.com/nos486/pgfort/internal/patroni"
	"github.com/nos486/pgfort/internal/render"
	"github.com/nos486/pgfort/internal/spec"
	"github.com/nos486/pgfort/internal/store"
)

// Credential and certificate rotation (plan §11.26, §11.16): the managed
// secrets with their age, rotation of one or all of them as a job, the
// certificate expiry of every node and re-issue from the internal CA.

// SecretStatus is one managed secret of a cluster. Values are never shown.
type SecretStatus struct {
	orchestrator.ManagedSecret
	// InUse: the cluster's rendered files reference the secret.
	InUse      bool   `json:"in_use"`
	State      string `json:"state,omitempty"`
	RotatedAt  string `json:"rotated_at,omitempty"`
	AgeDays    *int   `json:"age_days,omitempty"`
	LastActor  string `json:"last_actor,omitempty"`
	LastDetail string `json:"last_detail,omitempty"`
}

// RotationMaxAgeDays is the periodic rotation interval of plan §11.26.
const RotationMaxAgeDays = 90

func needReason(w http.ResponseWriter, r *http.Request) (string, bool) {
	reason := strings.TrimSpace(r.Header.Get("X-PgFort-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PgFort-Reason is required"))
		return "", false
	}
	return reason, true
}

func usedSecrets(c *spec.Cluster) map[string]bool {
	used := map[string]bool{}
	files, err := render.Cluster(c)
	if err != nil {
		return used
	}
	for _, fl := range files {
		for _, f := range fl {
			for _, n := range render.SecretNames(f.Content) {
				used[n] = true
			}
		}
	}
	return used
}

// getSecrets lists the managed secrets with their last rotation.
func (s *Server) getSecrets(w http.ResponseWriter, r *http.Request) {
	c, _, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	rot, err := s.Store.Rotations(r.Context(), c.Name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	used := usedSecrets(c)
	now := time.Now()
	out := []SecretStatus{}
	for _, m := range orchestrator.ManagedSecrets {
		st := SecretStatus{ManagedSecret: m, InUse: used[m.Name]}
		if x, ok := rot[m.Name]; ok {
			st.State, st.RotatedAt, st.LastActor, st.LastDetail = x.State, x.RotatedAt, x.Actor, x.Detail
			if t, err := time.Parse(time.RFC3339Nano, x.RotatedAt); err == nil {
				d := int(now.Sub(t).Hours() / 24)
				st.AgeDays = &d
			}
		}
		out = append(out, st)
	}
	writeJSON(w, http.StatusOK, map[string]any{"cluster": c.Name, "max_age_days": RotationMaxAgeDays, "secrets": out})
}

// rotateSecret rotates one secret ({secret}) or, for "all", every managed
// secret the cluster uses in the safe order, as one job.
func (s *Server) rotateSecret(w http.ResponseWriter, r *http.Request) {
	reason, ok := needReason(w, r)
	if !ok {
		return
	}
	if s.Connect == nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("agent connections are not configured"))
		return
	}
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	used := usedSecrets(c)
	var list []orchestrator.ManagedSecret
	if name := r.PathValue("secret"); name == "all" {
		for _, m := range orchestrator.ManagedSecrets {
			if m.Manual == "" && used[m.Name] && !(c.IsStandbyCluster() && slices.Contains(spec.DRSharedSecrets, m.Name)) {
				list = append(list, m)
			}
		}
	} else {
		m, ok := orchestrator.LookupSecret(name)
		switch {
		case !ok:
			writeErr(w, http.StatusNotFound, fmt.Errorf("%q is not a managed secret", name))
			return
		case m.Manual != "":
			writeErr(w, http.StatusUnprocessableEntity, fmt.Errorf("%s is not rotated automatically: %s", m.Name, m.Manual))
			return
		case c.IsStandbyCluster() && slices.Contains(spec.DRSharedSecrets, m.Name):
			writeErr(w, http.StatusUnprocessableEntity, fmt.Errorf("%s is a DR site and has this password from its primary site: rotate it on %s, and it comes here by itself", c.Name, c.DR.StandbyOf.Cluster))
			return
		case !used[m.Name]:
			writeErr(w, http.StatusUnprocessableEntity, fmt.Errorf("cluster %s does not use %s", c.Name, m.Name))
			return
		}
		list = []orchestrator.ManagedSecret{m}
	}
	if len(list) == 0 {
		writeErr(w, http.StatusUnprocessableEntity, errors.New("nothing to rotate"))
		return
	}
	if applied, err := s.appliedVersion(r.Context(), c.Name); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	} else if applied > 0 {
		if _, err := s.appliedSpec(r.Context(), c.Name, applied); err != nil {
			writeErr(w, http.StatusConflict, err)
			return
		}
	}
	who := actor(r)
	s.startJob(w, r, "rotate", c.Name, version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		conn, err := s.Connect(c)
		if err != nil {
			return "", err
		}
		for _, m := range list {
			if err := s.rotateOne(ctx, c, conn, jobAhead{}, m, who, reason, emit); err != nil {
				return "", err
			}
		}
		s.rotated(ctx, c.Name, who)
		return "", nil
	})
}

// rotated is called after passwords changed. A controller that comes back from
// a backup must know them, so the backup does not wait for the night.
func (s *Server) rotated(ctx context.Context, cluster, who string) {
	if err := s.Store.SetState(context.WithoutCancel(ctx), rotationRetryKey(cluster), ""); err != nil {
		s.Log.Warn("rotation state", "cluster", cluster, "err", err)
	}
	s.backupSoon(who, "passwords of "+cluster+" changed")
}

// A rotation that stopped in the middle leaves PostgreSQL with one password
// and some servers with the other. It is finished before anything else writes
// passwords, and LateLoop finishes it when nobody does.

type rotationRetry struct {
	Tries int       `json:"tries,omitempty"`
	Next  time.Time `json:"next,omitzero"`
	// Held: only a person goes on with it (HoldOperations).
	Held bool `json:"held,omitempty"`
	// Error is why the last try failed, for Secrets. Apply: it waits for an
	// Apply (errApplyFirst), and no try is made before that.
	Error   string   `json:"error,omitempty"`
	Secrets []string `json:"secrets,omitempty"`
	Apply   bool     `json:"apply,omitempty"`
}

// After rotationTries the panel asks for a person, and the controller tries
// again only every rotationPause: an unfinished rotation holds up every other
// job, so it must not wait for somebody who does not look.
const (
	rotationTries = 5
	rotationPause = 6 * time.Hour
)

func rotationRetryKey(cluster string) string { return "rotation_retry/" + cluster }

func (s *Server) rotationRetry(ctx context.Context, cluster string) (rotationRetry, error) {
	var x rotationRetry
	v, err := s.Store.Setting(ctx, rotationRetryKey(cluster))
	if err != nil || v == "" {
		return x, err
	}
	return x, json.Unmarshal([]byte(v), &x)
}

func (s *Server) setRotationRetry(ctx context.Context, cluster string, x rotationRetry) error {
	b, err := json.Marshal(x)
	if err != nil {
		return err
	}
	return s.Store.SetState(context.WithoutCancel(ctx), rotationRetryKey(cluster), string(b))
}

// pendingRotations are the unfinished rotations in the safe order.
func (s *Server) pendingRotations(ctx context.Context, cluster string) ([]orchestrator.ManagedSecret, []store.Rotation, error) {
	all, err := s.Store.Rotations(ctx, cluster)
	if err != nil {
		return nil, nil, err
	}
	var out []orchestrator.ManagedSecret
	var rot []store.Rotation
	for _, m := range orchestrator.ManagedSecrets {
		if r, ok := all[m.Name]; ok && r.State == store.RotationPending {
			out, rot = append(out, m), append(rot, r)
		}
	}
	return out, rot, nil
}

// jobAhead is what a job that finishes a rotation on its way does after it.
type jobAhead struct {
	// version is the one it brings to every server, 0 when it does not.
	version int
	// leaving are the servers it removes or rebuilds. One that does not answer
	// would else be in the way of its own repair.
	leaving []string
}

// finishRotations finishes the unfinished rotations inside a job of the
// cluster and brings secrets up to date.
func (s *Server) finishRotations(ctx context.Context, c *spec.Cluster, conn *orchestrator.Conn, next jobAhead, secrets map[string]string, emit func(orchestrator.Event)) error {
	list, _, err := s.pendingRotations(ctx, c.Name)
	if err != nil || len(list) == 0 {
		return err
	}
	return s.finishThese(ctx, c, conn, next, secrets, list, emit)
}

func (s *Server) finishThese(ctx context.Context, c *spec.Cluster, conn *orchestrator.Conn, next jobAhead, secrets map[string]string, list []orchestrator.ManagedSecret, emit func(orchestrator.Event)) error {
	for _, m := range list {
		if err := s.rotateOne(ctx, c, conn, next, m, "pgfort", "finish the unfinished rotation", emit); err != nil {
			// A rotation that went back to the old password is finished as well.
			if l, _, perr := s.pendingRotations(ctx, c.Name); perr != nil || slices.ContainsFunc(l, func(x orchestrator.ManagedSecret) bool { return x.Name == m.Name }) {
				return fmt.Errorf("the change of a password has to be finished first: %w", err)
			}
		}
	}
	s.rotated(ctx, c.Name, "pgfort")
	fresh, err := s.Store.Secrets(ctx, c.Name)
	maps.Copy(secrets, fresh)
	return err
}

// settle finishes the unfinished rotations before a rollout, and tells it which
// server a major upgrade keeps stopped. It refuses a new server that holds the
// data of another cluster.
func (s *Server) settle(ctx context.Context, ro *orchestrator.Rollout, conn *orchestrator.Conn, next jobAhead, emit func(orchestrator.Event)) error {
	var err error
	if ro.Kept, err = s.keptServer(ctx, ro.Cluster.Name); err != nil {
		return err
	}
	if err := s.refuseStrangers(ctx, ro.Cluster, conn, emit); err != nil {
		return err
	}
	if err := s.finishRotations(ctx, ro.Cluster, conn, next, ro.Secrets, emit); err != nil {
		return err
	}
	if conn.Patroni == nil && conn.HTTP != nil {
		ro.Patroni = &patroni.Client{HTTP: conn.HTTP, Username: "patroni", Password: ro.Secrets["patroni_rest"]}
	}
	return nil
}

func (s *Server) finishRotationOf(ctx context.Context, name string) error {
	list, _, err := s.pendingRotations(ctx, name)
	if err != nil || s.Connect == nil || s.jobs.busy(name) {
		return err
	}
	from, behind, err := s.behindPrimary(ctx, name)
	if err != nil {
		return err
	}
	pending := len(list) > 0
	for _, m := range behind {
		if !slices.Contains(list, m) {
			list = append(list, m)
		}
	}
	x, err := s.rotationRetry(ctx, name)
	if err != nil {
		return err
	}
	if len(list) == 0 {
		if x.Error == "" {
			return nil
		}
		return s.setRotationRetry(ctx, name, rotationRetry{})
	}
	secretNames := make([]string, len(list))
	for i, m := range list {
		secretNames[i] = m.Name
	}
	c, _, version, err := s.storedCluster(ctx, name)
	if err != nil {
		return err
	}
	applied, err := s.appliedVersion(ctx, name)
	if err != nil {
		return err
	}
	if applied > 0 && !x.Held {
		_, err := s.appliedSpec(ctx, name, applied)
		var first errApplyFirst
		if errors.As(err, &first) {
			if x.Apply && x.Error == err.Error() {
				return nil
			}
			return s.setRotationRetry(ctx, name, rotationRetry{Error: err.Error(), Secrets: secretNames, Apply: true})
		}
		if err != nil {
			return err
		}
	}
	if x.Held || s.now().Before(x.Next) {
		return nil
	}
	conn, secrets, err := s.connect(ctx, c)
	if err != nil {
		return err
	}
	why := "finish the unfinished change of " + list[0].Name
	if !pending {
		why = "take over the password change of " + from
	}
	_, err = s.launchJob(ctx, "pgfort", "rotate", name, version, why, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		err := s.finishThese(ctx, c, conn, jobAhead{}, secrets, list, emit)
		if left, lerr := s.stillBehind(ctx, name, list); err == nil && !pending {
			if err = lerr; left {
				err = errors.New("the change has not arrived yet; PgFort tries again")
			}
		}
		if err != nil {
			x.Tries++
			wait := min(time.Hour, time.Minute<<min(x.Tries, 6))
			if pending && x.Tries >= rotationTries {
				wait = rotationPause
			}
			x.Next = s.now().Add(wait).UTC()
			x.Error, x.Secrets, x.Apply = err.Error(), secretNames, false
			err = errors.Join(err, s.setRotationRetry(ctx, name, x))
		}
		return "", err
	})
	var busy errBusy
	if errors.As(err, &busy) {
		return nil
	}
	return err
}

// RotationView is an unfinished rotation for the panel.
type RotationView struct {
	Secrets []string `json:"secrets"`
	Error   string   `json:"error,omitempty"`
	// Waits: only a person goes on with it.
	Waits bool `json:"waits"`
}

func (s *Server) rotationView(ctx context.Context, name string) *RotationView {
	list, rot, err := s.pendingRotations(ctx, name)
	if err != nil || s.jobs.busy(name) {
		return nil
	}
	x, _ := s.rotationRetry(ctx, name)
	if len(list) == 0 { // a DR site that has not taken a new password over
		if x.Error == "" {
			return nil
		}
		return &RotationView{Secrets: x.Secrets, Error: x.Error, Waits: x.Apply}
	}
	v := &RotationView{Waits: x.Held || x.Apply || x.Tries >= rotationTries, Error: x.Error}
	for i, m := range list {
		v.Secrets = append(v.Secrets, m.Name)
		v.Error = cmp.Or(v.Error, rot[i].Detail)
	}
	return v
}

func patroniFor(conn *orchestrator.Conn) func(string) orchestrator.PatroniAPI {
	return func(pw string) orchestrator.PatroniAPI {
		if conn.Patroni != nil {
			return conn.Patroni
		}
		return &patroni.Client{HTTP: conn.HTTP, Username: "patroni", Password: pw}
	}
}

func (s *Server) rotateOne(ctx context.Context, c *spec.Cluster, conn *orchestrator.Conn, next jobAhead, m orchestrator.ManagedSecret, who, reason string, emit func(orchestrator.Event)) error {
	// The files come from the version the servers run: a saved change that
	// nobody applied yet does not slip in.
	version, err := s.appliedVersion(ctx, c.Name)
	if err != nil {
		return err
	}
	if version > 0 {
		runs, err := s.appliedSpec(ctx, c.Name, version)
		switch {
		case err == nil:
			c = runs
			if conn, err = s.Connect(c); err != nil {
				return err
			}
		case next.version > 0 && s.sameMajor(ctx, c) == nil:
			version = next.version // the job brings the servers to c anyway
		default:
			return err
		}
	} else if _, _, version, err = s.storedCluster(ctx, c.Name); err != nil {
		return err
	}
	want, replicated, err := s.fromPrimary(ctx, c, m)
	if err != nil {
		return err
	}
	old, value, resumed, err := s.Store.BeginRotationTo(ctx, c.Name, m.Name, who, want)
	if err != nil {
		return err
	}
	if old == value {
		emit(orchestrator.Event{Stage: "rotate " + m.Name, Status: orchestrator.Skipped, Detail: "this password is in use already"})
		return s.Store.AbortRotation(ctx, c.Name, m.Name, "nothing to change")
	}
	if resumed {
		emit(orchestrator.Event{Stage: "rotate " + m.Name, Status: orchestrator.Started, Detail: "resuming the pending rotation with its new value"})
	}
	secrets, err := s.Store.Secrets(ctx, c.Name)
	if err != nil {
		return err
	}
	kept, err := s.keptServer(ctx, c.Name)
	if err != nil {
		return err
	}
	x := &orchestrator.SecretRotation{
		Cluster: c, Nodes: conn.Nodes, Probe: conn.Probe, HTTP: conn.HTTP, Secrets: secrets,
		Secret: m, Old: old, New: value, Patroni: patroniFor(conn), Options: s.ApplyOptions, OnEvent: emit,
		Replicated: replicated, Leaving: next.leaving, Kept: kept,
	}
	res := x.Run(ctx)
	target := c.Name + "/" + m.Name
	if len(res.Left) > 0 {
		if err := s.keepLate(ctx, c, version, version, res.Left, false); err != nil {
			res.Err = errors.Join(res.Err, fmt.Errorf("remember the servers to finish later: %w", err))
			res.RolledBack = false
		}
	}
	switch {
	case res.Err == nil:
		if err := s.Store.FinishRotation(ctx, c.Name, m.Name); err != nil {
			return fmt.Errorf("%s: the new value is in use but was not stored: %w; run the rotation again to finish", m.Name, err)
		}
		_ = s.Store.Audit(ctx, who, "secret.rotate", target, reason)
		return nil
	case res.RolledBack && !(resumed && res.Untouched):
		_ = s.Store.AbortRotation(ctx, c.Name, m.Name, res.Err.Error())
		_ = s.Store.Audit(ctx, who, "secret.rotate.rollback", target, res.Err.Error())
	default:
		_ = s.Store.NoteRotation(ctx, c.Name, m.Name, res.Err.Error())
		_ = s.Store.Audit(ctx, who, "secret.rotate.pending", target, res.Err.Error())
	}
	return fmt.Errorf("%s: %w", m.Name, res.Err)
}

// CertStatus is one certificate file on one node.
type CertStatus struct {
	Node string `json:"node"`
	agent.CertInfo
	DaysLeft int    `json:"days_left"`
	Status   string `json:"status"` // ok | warning | critical | expired
}

// NodeCerts is the certificate list of one node, or why it is missing.
type NodeCerts struct {
	Node  string       `json:"node"`
	Error string       `json:"error,omitempty"`
	Certs []CertStatus `json:"certs"`

	gone bool // nothing answered: no server there, or no agent
}

// Expiry thresholds of plan §11.16 (leaves; the CA warns from 180 days).
const (
	certWarnDays   = 30
	certCritDays   = 7
	caWarnDays     = 180
	reissueDefault = 60
)

func certStatus(notAfter time.Time, isCA bool, now time.Time) (int, string) {
	left := notAfter.Sub(now)
	days := int(left.Hours() / 24)
	warn := certWarnDays
	if isCA {
		warn = caWarnDays
	}
	switch {
	case left <= 0:
		return days, "expired"
	case days < certCritDays:
		return days, "critical"
	case days < warn:
		return days, "warning"
	}
	return days, "ok"
}

func (s *Server) collectCerts(ctx context.Context, c *spec.Cluster, conn *orchestrator.Conn) []NodeCerts {
	out := make([]NodeCerts, len(c.Servers))
	now := time.Now()
	var wg sync.WaitGroup
	for i, srv := range c.Servers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			nc := NodeCerts{Node: srv.Name, Certs: []CertStatus{}}
			cn, ok := conn.Nodes[srv.Name].(orchestrator.CertNode)
			if !ok {
				nc.Error = "the agent cannot list certificates (upgrade the agent)"
				out[i] = nc
				return
			}
			cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
			defer cancel()
			list, err := cn.Certs(cctx)
			if err != nil {
				nc.Error = err.Error()
				nc.gone = dialer.Silent(err) || errors.Is(err, syscall.ECONNREFUSED)
			}
			for _, ci := range list {
				d, st := certStatus(ci.NotAfter, ci.IsCA, now)
				nc.Certs = append(nc.Certs, CertStatus{Node: srv.Name, CertInfo: ci, DaysLeft: d, Status: st})
			}
			if !dialer.Silent(err) { // a server that is off runs no service either
				nc.Certs = append(nc.Certs, s.staleServices(cctx, c, srv, now)...)
			}
			out[i] = nc
		}()
	}
	wg.Wait()
	return out
}

// servedPath marks an expired certificate that a service still presents.
const servedPath = "running service on port "

// staleServices returns the expired certificates that the Patroni API and
// HAProxy of a server still present. The files can already be new, as after
// pgfort bootstrap -skip-standards, which reloads no service.
func (s *Server) staleServices(ctx context.Context, c *spec.Cluster, srv spec.Server, now time.Time) []CertStatus {
	if s.ServedCert == nil {
		return nil
	}
	var ports []int
	if srv.Has(spec.RoleDB) {
		ports = append(ports, c.Network.Ports.PatroniAPI)
	}
	if srv.Has(spec.RoleLB) {
		ports = append(ports, c.Network.Ports.HAStats)
	}
	var out []CertStatus
	for _, p := range ports {
		crt, err := s.ServedCert(ctx, net.JoinHostPort(srv.IP, strconv.Itoa(p)))
		if err != nil || crt.NotAfter.After(now) {
			continue // a service that is down is not this page's business
		}
		d, st := certStatus(crt.NotAfter, false, now)
		out = append(out, CertStatus{Node: srv.Name, DaysLeft: d, Status: st, CertInfo: agent.CertInfo{
			Path: servedPath + strconv.Itoa(p), Subject: crt.Subject.CommonName, Issuer: crt.Issuer.CommonName,
			Serial: crt.SerialNumber.Text(16), NotBefore: crt.NotBefore.UTC(), NotAfter: crt.NotAfter.UTC()}})
	}
	return out
}

// getCerts lists every certificate of the cluster's nodes and the CA.
func (s *Server) getCerts(w http.ResponseWriter, r *http.Request) {
	c, _, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	if s.Connect == nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("agent connections are not configured"))
		return
	}
	conn, err := s.Connect(c)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	nodes := s.collectCerts(r.Context(), c, conn)
	resp := map[string]any{"cluster": c.Name, "nodes": nodes, "warn_days": certWarnDays, "critical_days": certCritDays,
		"auto_renew": s.renewInfo(c, nodes)}
	if why := s.scrapeKeys.why(c.Name); why != "" {
		resp["scrape_key_waits"] = why
	}
	if s.CA != nil {
		d, st := certStatus(s.CA.Cert.NotAfter, true, time.Now())
		resp["ca"] = map[string]any{"subject": s.CA.Cert.Subject.CommonName, "not_after": s.CA.Cert.NotAfter.UTC(), "days_left": d, "status": st}
	}
	writeJSON(w, http.StatusOK, resp)
}

// ReissueRequest selects the servers whose certificates are re-issued.
type ReissueRequest struct {
	// Nodes names servers explicitly.
	Nodes []string `json:"nodes,omitempty"`
	// All re-issues every server.
	All bool `json:"all,omitempty"`
	// WithinDays (default 60), when no node is named: servers with a leaf
	// certificate that expires within this many days.
	WithinDays int `json:"within_days,omitempty"`
}

// reissueCerts re-issues leaf certificates from the internal CA as a job.
func (s *Server) reissueCerts(w http.ResponseWriter, r *http.Request) {
	reason, ok := needReason(w, r)
	if !ok {
		return
	}
	var req ReissueRequest
	if r.ContentLength != 0 {
		dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil && !errors.Is(err, io.EOF) {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
	}
	if s.CA == nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("the internal CA is not loaded"))
		return
	}
	if s.Connect == nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("agent connections are not configured"))
		return
	}
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	conn, secrets, err := s.connect(r.Context(), c)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	targets := req.Nodes
	for _, n := range targets {
		if _, ok := c.Server(n); !ok {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("no server %q in the cluster", n))
			return
		}
	}
	switch {
	case req.All:
		targets = nil
		for _, srv := range c.Servers {
			targets = append(targets, srv.Name)
		}
	case len(targets) == 0:
		within := req.WithinDays
		if within <= 0 {
			within = reissueDefault
		}
		for _, nc := range s.collectCerts(r.Context(), c, conn) {
			for _, ci := range nc.Certs {
				if !ci.IsCA && ci.DaysLeft < within {
					targets = append(targets, nc.Node)
					break
				}
			}
		}
		if len(targets) == 0 {
			writeJSON(w, http.StatusOK, map[string]any{"job": "", "message": "no leaf certificate expires within " + strconv.Itoa(within) + " days"})
			return
		}
	}
	sort.Strings(targets)
	api := patroniFor(conn)(secrets["patroni_rest"])
	who := actor(r)
	s.startJob(w, r, "certs", c.Name, version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		emit(orchestrator.Event{Stage: "certificates", Status: orchestrator.Started, Detail: "servers: " + strings.Join(targets, ", ")})
		x := &orchestrator.CertReissue{Cluster: c, Nodes: conn.Nodes, Probe: conn.Probe, CA: s.CA, Targets: targets,
			Patroni: api, Options: s.ApplyOptions, OnEvent: emit}
		err := x.Run(ctx)
		if err == nil {
			_ = s.Store.Audit(ctx, who, "certs.reissue", c.Name, strings.Join(targets, ", ")+": "+reason)
		}
		return "", err
	})
}

// vipCerts re-issues the database servers' certificates that do not carry
// the VIP although another site connects to it with sslmode=verify-full:
// servers bootstrapped before dr.site_nets was set.
func (s *Server) vipCerts(ctx context.Context, c *spec.Cluster, conn *orchestrator.Conn, api orchestrator.PatroniAPI, emit func(orchestrator.Event)) error {
	if len(c.DR.SiteNets) == 0 || c.Network.VIP == "" || s.CA == nil {
		return nil
	}
	var targets []string
	for _, nc := range s.collectCerts(ctx, c, conn) {
		if sv, ok := c.Server(nc.Node); !ok || !sv.Has(spec.RoleDB) {
			continue
		}
		for _, ci := range nc.Certs {
			if ci.Path == postgresCertPath && !slices.Contains(ci.IPs, c.Network.VIP) {
				targets = append(targets, nc.Node)
			}
		}
	}
	if len(targets) == 0 {
		return nil
	}
	emit(orchestrator.Event{Stage: "certificates", Status: orchestrator.Started, Detail: "add the VIP for the other site: " + strings.Join(targets, ", ")})
	x := &orchestrator.CertReissue{Cluster: c, Nodes: conn.Nodes, Probe: conn.Probe, CA: s.CA, Targets: targets,
		Patroni: api, Options: s.ApplyOptions, OnEvent: emit}
	return x.Run(ctx)
}

const postgresCertPath = "/app/postgres/config/certs/server.crt"
