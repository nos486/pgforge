package controller

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/nos486/pgforge/internal/bundle"
	"github.com/nos486/pgforge/internal/registry"
	"github.com/nos486/pgforge/internal/spec"
)

// The internal registry (plan §13b): the authenticating gateway's access
// rules, the image list with trust and use, plain image uploads into the
// unverified namespace, trusting them, consumers outside the clusters,
// retention, garbage collection and the disk metric.

// registryState is the controller's registry bookkeeping.
type registryState struct {
	gate    registryGate
	mu      sync.Mutex
	nodes   map[string]string // node IP -> "cluster/node", refreshed every minute
	nodesAt time.Time
	// joining are machines a job is preparing right now (nodeprep.go).
	joining map[string]string
}

// Consumer is a server outside the clusters that may pull (plan §13b.1).
type Consumer struct {
	Name     string   `json:"name"`
	CIDRs    []string `json:"cidrs"`
	Hash     string   `json:"hash,omitempty"`
	Created  string   `json:"created"`
	LastUsed string   `json:"last_used,omitempty"`
}

var consumerNameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)

func (s *Server) consumers(ctx context.Context) ([]Consumer, error) {
	v, err := s.Store.Setting(ctx, "registry/consumers")
	out := []Consumer{}
	if err != nil || v == "" {
		return out, err
	}
	return out, json.Unmarshal([]byte(v), &out)
}

func (s *Server) putConsumers(ctx context.Context, l []Consumer, who string) error {
	b, _ := json.Marshal(l)
	return s.Store.PutSetting(ctx, "registry/consumers", string(b), who)
}

func tokenSHA(tok string) string {
	h := sha256.Sum256([]byte(tok))
	return hex.EncodeToString(h[:])
}

// registryRecheck is how old the list of servers may be for an address that is
// not in it.
var registryRecheck = time.Second

// nodeOf maps a source IP to a server of a stored cluster.
func (s *Server) nodeOf(ctx context.Context, ip string) (string, bool) {
	rs := &s.registry
	rs.mu.Lock()
	defer rs.mu.Unlock()
	// A server that joined a moment ago is not in the list yet, and its first
	// pull must not fail.
	_, known := rs.nodes[ip]
	if age := time.Since(rs.nodesAt); rs.nodes == nil || age > time.Minute || !known && age > registryRecheck {
		rs.nodes = map[string]string{}
		rows, _ := s.Store.ListClusters(ctx)
		for _, row := range rows {
			full, err := s.Store.GetCluster(ctx, row.Name)
			if err != nil {
				continue
			}
			c, _, err := parseSpec(strings.NewReader(full.Spec))
			if err != nil {
				continue
			}
			for _, sv := range c.Servers {
				rs.nodes[sv.IP] = c.Name + "/" + sv.Name
			}
			for _, ip := range c.Network.StandbyControllers {
				rs.nodes[ip] = "standby-controller/" + ip // mirrors the registry
			}
		}
		rs.nodesAt = time.Now()
	}
	n, ok := rs.nodes[ip]
	if !ok {
		n, ok = rs.joining[ip]
	}
	return n, ok
}

// RegistryAuthorize identifies a registry request:
//   - a consumer token (pgfr_...) from one of its networks: pull;
//   - a panel session or API token: push for admins, pull for the rest;
//   - no credentials from a server of a stored cluster: pull (the firewall
//     opens the registry port to those servers only).
func (s *Server) RegistryAuthorize(r *http.Request) (string, registry.Access) {
	ctx := r.Context()
	ip := clientIP(r)
	if _, pass, ok := r.BasicAuth(); ok {
		switch {
		case strings.HasPrefix(pass, "pgfr_"):
			l, err := s.consumers(ctx)
			if err != nil {
				return "", registry.NoAccess
			}
			h := tokenSHA(pass)
			for i, c := range l {
				if subtle.ConstantTimeCompare([]byte(c.Hash), []byte(h)) != 1 {
					continue
				}
				if !inCIDRs(ip, c.CIDRs) {
					return "", registry.NoAccess
				}
				if time.Since(parseRFC3339(c.LastUsed)) > time.Hour {
					l[i].LastUsed = time.Now().UTC().Format(time.RFC3339)
					_ = s.putConsumers(context.Background(), l, "registry")
				}
				return "consumer:" + c.Name, registry.PullAccess
			}
			return "", registry.NoAccess
		default:
			se, err := s.Store.LookupSession(ctx, pass, SessionIdle)
			if err != nil {
				return "", registry.NoAccess
			}
			u, err := s.Store.GetUser(ctx, se.User)
			if err != nil || u.Disabled {
				return "", registry.NoAccess
			}
			if (&Principal{Perms: Roles[u.Role]}).Can(PermAdmin) {
				return u.Name, registry.PushAccess
			}
			return u.Name, registry.PullAccess
		}
	}
	if n, ok := s.nodeOf(ctx, ip); ok {
		return "node:" + n, registry.PullAccess
	}
	return "", registry.NoAccess
}

func parseRFC3339(v string) time.Time {
	t, _ := time.Parse(time.RFC3339, v)
	return t
}

func inCIDRs(ip string, cidrs []string) bool {
	a := net.ParseIP(ip)
	for _, c := range cidrs {
		if _, n, err := net.ParseCIDR(c); err == nil && a != nil && n.Contains(a) {
			return true
		}
	}
	return false
}

// RegistryReadOnly reports a running garbage collection.
func (s *Server) RegistryReadOnly() bool {
	return s.registry.gate.collecting()
}

func (s *Server) regClient(w http.ResponseWriter) *registry.Client {
	if s.Bundles == nil || s.Bundles.Registry == nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("no registry is configured (serve -registry-url)"))
		return nil
	}
	return s.Bundles.Registry
}

// rollbackVersions is how many earlier config versions of a cluster keep
// their images, so a rollback to their images still finds them.
const rollbackVersions = 5

// inUse lists the images the stored clusters reference, repo:tag -> users: the
// current spec ("main"), the version that runs, the last earlier versions
// ("main v7") and the newest one with other images, whatever was changed since
// that update. An error means that the list is not complete.
func (s *Server) inUse(ctx context.Context) (map[string][]string, error) {
	out := map[string][]string{}
	images := func(specText string) (string, error) {
		c, _, err := parseSpec(strings.NewReader(specText))
		if err != nil {
			return "", err
		}
		return strings.Join(imageRefs(c), " "), nil
	}
	add := func(refs, who string) {
		for _, ref := range strings.Fields(refs) {
			repo, tag, err := registry.SplitRef(ref)
			if err != nil {
				continue
			}
			k := repo + ":" + tag
			if l := out[k]; len(l) == 0 || !strings.HasPrefix(who, l[len(l)-1]+" ") && l[len(l)-1] != who {
				out[k] = append(out[k], who)
			}
		}
	}
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return nil, err
	}
	applied, _, err := s.Store.LatestApplies(ctx)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		full, err := s.Store.GetCluster(ctx, row.Name)
		if err != nil {
			return nil, fmt.Errorf("cluster %s: %w", row.Name, err)
		}
		now, err := images(full.Spec)
		if err != nil {
			return nil, fmt.Errorf("cluster %s: %w", row.Name, err)
		}
		add(now, row.Name)
		hist, err := s.Store.History(ctx, row.Name)
		if err != nil {
			return nil, fmt.Errorf("cluster %s: %w", row.Name, err)
		}
		other := false // a version with other images was found
		for i, v := range hist {
			if v.Version == full.Version || i > rollbackVersions && (other || i > 500) && v.Version != applied[row.Name].Version {
				continue
			}
			old, err := s.Store.GetVersion(ctx, row.Name, v.Version)
			if err != nil {
				return nil, fmt.Errorf("cluster %s version %d: %w", row.Name, v.Version, err)
			}
			refs, err := images(old.Spec)
			if err != nil && v.Version == applied[row.Name].Version {
				return nil, fmt.Errorf("cluster %s version %d, which runs: %w", row.Name, v.Version, err)
			}
			if err != nil {
				continue // from before a change of the format: nothing can go back to it
			}
			if i <= rollbackVersions || !other && refs != now || v.Version == applied[row.Name].Version {
				add(refs, fmt.Sprintf("%s v%d", row.Name, v.Version))
			}
			other = other || refs != now
		}
	}
	return out, nil
}

// imageRefs are the image references of a cluster spec.
func imageRefs(c *spec.Cluster) []string {
	b, _ := json.Marshal(c.Images)
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	var out []string
	for k, v := range m {
		if str, ok := v.(string); ok && k != "registry" && str != "" {
			out = append(out, str)
		}
	}
	sort.Strings(out)
	return out
}

// RegistryImage is an image with its trust and use.
type RegistryImage struct {
	registry.Image
	UsedBy []string `json:"used_by,omitempty"`
}

func (s *Server) registryImages(w http.ResponseWriter, r *http.Request) {
	c := s.regClient(w)
	if c == nil {
		return
	}
	l, err := c.List(r.Context())
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	use, err := s.inUse(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("cannot tell which images are in use: %w", err))
		return
	}
	out := make([]RegistryImage, 0, len(l))
	for _, im := range l {
		var by []string // "main" or "main v7"; an unseen cluster still counts as a use
		for _, who := range use[im.Ref()] {
			name, _, _ := strings.Cut(who, " ")
			if !sees(r, name) {
				who = "another cluster"
			}
			if !slices.Contains(by, who) {
				by = append(by, who)
			}
		}
		out = append(out, RegistryImage{Image: im, UsedBy: by})
	}
	writeJSON(w, http.StatusOK, map[string]any{"images": out, "read_only": s.RegistryReadOnly(), "disk": registryDisk(s.RegistryDataDir)})
}

type imageRefBody struct {
	Repo  string `json:"repo"`
	Tag   string `json:"tag"`
	ToTag string `json:"to_tag,omitempty"`
}

// trustImage copies an unverified image into the trusted namespace, so
// cluster specs may use it. An admin decides; the audit log keeps it.
func (s *Server) trustImage(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	c := s.regClient(w)
	if c == nil {
		return
	}
	var b imageRefBody
	if err := decodeBody(w, r, &b); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if !strings.HasPrefix(b.Repo, registry.UnverifiedPrefix) {
		writeErr(w, http.StatusBadRequest, errors.New("only images under "+registry.UnverifiedPrefix+" need trusting"))
		return
	}
	to := strings.TrimPrefix(b.Repo, registry.UnverifiedPrefix)
	if b.ToTag == "" {
		b.ToTag = b.Tag
	}
	if d, _ := c.ManifestDigest(r.Context(), to, b.ToTag); d != "" {
		writeErr(w, http.StatusConflict, fmt.Errorf("%s:%s already exists (%s); pick another tag", to, b.ToTag, d))
		return
	}
	if s.RegistryReadOnly() {
		writeErr(w, http.StatusServiceUnavailable, errors.New("garbage collection runs"))
		return
	}
	done, err := s.registry.gate.write(r.Context())
	if err != nil {
		writeErr(w, http.StatusServiceUnavailable, err)
		return
	}
	defer done()
	d, err := c.Copy(r.Context(), b.Repo, b.Tag, to, b.ToTag)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "registry.trust", to+":"+b.ToTag, fmt.Sprintf("from %s:%s, %s: %s", b.Repo, b.Tag, d, reason))
	writeJSON(w, http.StatusOK, map[string]string{"repo": to, "tag": b.ToTag, "digest": d})
}

// deleteImage removes a tag that no cluster references.
func (s *Server) deleteImage(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	c := s.regClient(w)
	if c == nil {
		return
	}
	repo, tag := r.URL.Query().Get("repo"), r.URL.Query().Get("tag")
	use, err := s.inUse(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("cannot tell which images are in use: %w", err))
		return
	}
	if used := use[repo+":"+tag]; len(used) > 0 {
		writeErr(w, http.StatusConflict, fmt.Errorf("%s:%s is used by %s", repo, tag, strings.Join(used, ", ")))
		return
	}
	// The registry deletes by digest, and with it every tag of that digest.
	twin, err := usedTwin(r.Context(), c, repo, tag, use)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	if twin != "" {
		writeErr(w, http.StatusConflict, fmt.Errorf("%s:%s is the same image as %s, which is used by %s", repo, tag, twin, strings.Join(use[twin], ", ")))
		return
	}
	if s.RegistryReadOnly() {
		writeErr(w, http.StatusServiceUnavailable, errors.New("garbage collection runs"))
		return
	}
	d, err := c.Delete(r.Context(), repo, tag)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "registry.delete", repo+":"+tag, d+": "+reason)
	w.WriteHeader(http.StatusNoContent)
}

// usedTwin finds another tag in repo that is in use and has the same digest.
func usedTwin(ctx context.Context, c *registry.Client, repo, tag string, use map[string][]string) (string, error) {
	d, err := c.ManifestDigest(ctx, repo, tag)
	if err != nil || d == "" {
		return "", err
	}
	tags, err := c.Tags(ctx, repo)
	if err != nil {
		return "", err
	}
	for _, t := range tags {
		if t == tag || len(use[repo+":"+t]) == 0 {
			continue
		}
		td, err := c.ManifestDigest(ctx, repo, t)
		if err != nil {
			return "", err
		}
		if td == d {
			return repo + ":" + t, nil
		}
	}
	return "", nil
}

// retention keeps the newest keep tags of every repository plus every tag
// a cluster uses; with dry_run it only lists what would go.
func (s *Server) retention(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	c := s.regClient(w)
	if c == nil {
		return
	}
	var b struct {
		Keep   int  `json:"keep"`
		DryRun bool `json:"dry_run"`
	}
	if err := decodeBody(w, r, &b); err != nil || b.Keep < 1 {
		writeErr(w, http.StatusBadRequest, errors.New("keep must be 1 or more"))
		return
	}
	l, err := c.List(r.Context())
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	use, err := s.inUse(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("cannot tell which images are in use: %w", err))
		return
	}
	byRepo := map[string][]registry.Image{}
	for _, im := range l {
		byRepo[im.Repo] = append(byRepo[im.Repo], im)
	}
	var drop []registry.Image
	for _, ims := range byRepo {
		sort.SliceStable(ims, func(i, j int) bool { return ims[i].Created > ims[j].Created })
		inUseDigest := map[string]bool{}
		for _, im := range ims {
			if len(use[im.Ref()]) > 0 {
				inUseDigest[im.Digest] = true
			}
		}
		for i, im := range ims {
			// Deleting a manifest drops every tag of its digest, so a
			// digest that a kept tag shares stays.
			if i >= b.Keep && !inUseDigest[im.Digest] {
				shared := false
				for _, k := range ims[:b.Keep] {
					shared = shared || k.Digest == im.Digest
				}
				if !shared {
					drop = append(drop, im)
				}
			}
		}
	}
	out := []string{}
	for _, im := range drop {
		out = append(out, im.Ref())
	}
	if b.DryRun {
		writeJSON(w, http.StatusOK, map[string]any{"would_delete": out})
		return
	}
	if s.RegistryReadOnly() {
		writeErr(w, http.StatusServiceUnavailable, errors.New("garbage collection runs"))
		return
	}
	var failed []string
	gone := map[string]bool{}
	for _, im := range drop {
		if k := im.Repo + "@" + im.Digest; im.Digest != "" {
			if gone[k] {
				continue // went with another tag of the same digest
			}
			gone[k] = true
		}
		if _, err := c.Delete(r.Context(), im.Repo, im.Tag); err != nil {
			failed = append(failed, im.Ref()+": "+err.Error())
		}
	}
	_ = s.Store.Audit(r.Context(), actor(r), "registry.retention", fmt.Sprintf("keep %d", b.Keep), fmt.Sprintf("%d deleted, %d failed: %s", len(drop)-len(failed), len(failed), reason))
	writeJSON(w, http.StatusOK, map[string]any{"deleted": out, "failed": failed})
}

// gcNode is what garbage collection needs from the controller host's agent.
type gcNode interface {
	RegistryGC(ctx context.Context) (string, error)
}

// registryGC runs the registry's garbage collection through the agent of
// the controller host; the gateway refuses writes meanwhile.
func (s *Server) registryGC(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	if s.Connect == nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("agent connections are not configured"))
		return
	}
	var node gcNode
	rows, _ := s.Store.ListClusters(r.Context())
	for _, row := range rows {
		full, err := s.Store.GetCluster(r.Context(), row.Name)
		if err != nil {
			continue
		}
		c, _, err := parseSpec(strings.NewReader(full.Spec))
		if err != nil || len(c.With(spec.RoleController)) == 0 {
			continue
		}
		conn, err := s.Connect(c)
		if err != nil {
			continue
		}
		if n, ok := conn.Nodes[c.With(spec.RoleController)[0].Name].(gcNode); ok {
			node = n
			break
		}
	}
	if node == nil {
		writeErr(w, http.StatusUnprocessableEntity, errors.New("no stored cluster names a controller server with an agent"))
		return
	}
	done, err := s.registry.gate.collect()
	if err != nil {
		writeErr(w, http.StatusConflict, err)
		return
	}
	defer done()
	before := registryDisk(s.RegistryDataDir)
	out, err := node.RegistryGC(r.Context())
	after := registryDisk(s.RegistryDataDir)
	detail := reason
	if before != nil && after != nil {
		detail = fmt.Sprintf("freed %d MB: %s", (int64(before.Used)-int64(after.Used))>>20, reason)
	}
	_ = s.Store.Audit(r.Context(), actor(r), "registry.gc", "", detail)
	if err != nil {
		writeErr(w, http.StatusBadGateway, fmt.Errorf("%v: %s", err, tailString(out, 1000)))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"output": tailString(out, 4000), "disk": after})
}

// DiskUsage of the registry's data directory.
type DiskUsage struct {
	Size  uint64  `json:"size"`
	Used  uint64  `json:"used"`
	Ratio float64 `json:"ratio"`
}

func registryDisk(dir string) *DiskUsage {
	if dir == "" {
		return nil
	}
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil || st.Blocks == 0 {
		return nil
	}
	size := st.Blocks * uint64(st.Bsize)
	used := size - st.Bavail*uint64(st.Bsize)
	return &DiskUsage{Size: size, Used: used, Ratio: float64(used) / float64(size)}
}

// --- consumers ---

func (s *Server) listConsumers(w http.ResponseWriter, r *http.Request) {
	l, err := s.consumers(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	for i := range l {
		l[i].Hash = ""
	}
	writeJSON(w, http.StatusOK, l)
}

// putConsumer creates a consumer (or replaces its token) and returns the
// token once: {cidrs: ["10.20.0.0/24"]}.
func (s *Server) putConsumer(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("consumer")
	if !consumerNameRE.MatchString(name) {
		writeErr(w, http.StatusBadRequest, errors.New("consumer names are lower-case letters, digits, '.', '_' or '-'"))
		return
	}
	var b struct {
		CIDRs []string `json:"cidrs"`
	}
	if err := decodeBody(w, r, &b); err != nil || len(b.CIDRs) == 0 {
		writeErr(w, http.StatusBadRequest, errors.New("at least one network (cidrs) is required"))
		return
	}
	for _, c := range b.CIDRs {
		if _, _, err := net.ParseCIDR(c); err != nil {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("invalid network %q", c))
			return
		}
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	tok := "pgfr_" + base64.RawURLEncoding.EncodeToString(raw)
	l, err := s.consumers(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	c := Consumer{Name: name, CIDRs: b.CIDRs, Hash: tokenSHA(tok), Created: time.Now().UTC().Format(time.RFC3339)}
	kept := l[:0]
	for _, x := range l {
		if x.Name != name {
			kept = append(kept, x)
		}
	}
	if err := s.putConsumers(r.Context(), append(kept, c), actor(r)); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "registry.consumer.put", name, strings.Join(b.CIDRs, ","))
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{"name": name, "cidrs": b.CIDRs, "token": tok,
		"login": "docker login <registry> -u " + name + " (password: the token); open the registry port to these networks in the firewall"})
}

func (s *Server) deleteConsumer(w http.ResponseWriter, r *http.Request) {
	l, err := s.consumers(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	kept, found := l[:0], false
	for _, x := range l {
		if x.Name == r.PathValue("consumer") {
			found = true
			continue
		}
		kept = append(kept, x)
	}
	if !found {
		writeErr(w, http.StatusNotFound, errors.New("no such consumer"))
		return
	}
	if err := s.putConsumers(r.Context(), kept, actor(r)); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "registry.consumer.delete", r.PathValue("consumer"), "")
	w.WriteHeader(http.StatusNoContent)
}

// --- plain image uploads ---

// verifyImageArchive reads an uploaded `docker save` archive: its tags and
// architecture. Its images are pushed under unverified/ (plan §13b.3).
func (s *Server) verifyImageArchive(w http.ResponseWriter, b *Bundles, st *BundleState, who, reason string) {
	if !b.claim(st.ID) {
		writeErr(w, http.StatusConflict, errors.New("the upload is busy"))
		return
	}
	done := false
	defer func() {
		if !done {
			b.release(st.ID)
		}
	}()
	content := b.path(st.ID, "content")
	_ = os.MkdirAll(content, 0o700)
	archive := b.path(st.ID, "content", "image.tar")
	if _, err := os.Stat(archive); err != nil {
		if err := os.Rename(b.path(st.ID, "upload.part"), archive); err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
	}
	tmp := b.path(st.ID, "tmp")
	_ = os.MkdirAll(tmp, 0o700)
	defer os.RemoveAll(tmp)
	a, err := registry.OpenArchive(archive, tmp)
	if err == nil {
		defer a.Close()
		if len(a.Tags()) == 0 {
			err = errors.New("the archive names no repo:tag; save it with a tag (docker save repo:tag)")
		}
	}
	if err != nil {
		st.Status, st.Error = BundleRejected, err.Error()
		_, done = b.finish(st), true
		_ = s.Store.Audit(context.Background(), who, "image.reject", st.ID, err.Error())
		writeJSON(w, http.StatusUnprocessableEntity, st)
		return
	}
	st.Images, st.Error = nil, ""
	var arches []string
	for _, t := range a.Tags() {
		arch, osName, _ := a.Platform(t)
		arches = append(arches, t+" "+osName+"/"+arch)
		st.Images = append(st.Images, BundleImage{Image: bundle.Image{Ref: t, File: "image.tar"}, Arch: arch})
	}
	st.Status = BundleVerified
	_, done = b.finish(st), true
	_ = s.Store.Audit(context.Background(), who, "image.verify", st.ID, "unverified upload: "+strings.Join(arches, ", ")+": "+reason)
	writeJSON(w, http.StatusOK, st)
}

// registryMetrics reports the registry's disk usage once per stored
// cluster, so every cluster's rule file carries the RegistryDisk alerts.
func (s *Server) registryMetrics(w http.ResponseWriter, r *http.Request) {
	d := registryDisk(s.RegistryDataDir)
	if d == nil {
		return
	}
	fmt.Fprint(w, "# HELP pgforge_registry_disk_used_ratio Used share of the filesystem holding the internal registry.\n# TYPE pgforge_registry_disk_used_ratio gauge\n")
	rows, _ := s.Store.ListClusters(r.Context())
	for _, row := range rows {
		fmt.Fprintf(w, "pgforge_registry_disk_used_ratio{cluster=%q} %.4f\n", row.Name, d.Ratio)
	}
	fmt.Fprint(w, "# HELP pgforge_registry_gc_running 1 while the registry's garbage collection runs (writes refused).\n# TYPE pgforge_registry_gc_running gauge\n")
	gc := 0
	if s.RegistryReadOnly() {
		gc = 1
	}
	fmt.Fprintf(w, "pgforge_registry_gc_running %d\n", gc)
}
