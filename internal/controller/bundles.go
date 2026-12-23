package controller

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/bundle"
	"github.com/nos486/pgforge/internal/extpkg"
	"github.com/nos486/pgforge/internal/registry"
)

// Offline bundles (plan §13, §13b): a signed bundle is uploaded in chunks
// (resumable), its signature and every checksum are verified, and its
// images are pushed into the internal registry. A rolling update
// (update.go) then pins the cluster to the pushed digests.

// Bundles keeps uploaded bundles under Dir, one directory per bundle.
type Bundles struct {
	Dir string
	// Keys are the trusted signing keys; a bundle signed by none is rejected.
	Keys []ed25519.PublicKey
	// Registry receives the images; nil disables pushing.
	Registry *registry.Client
	// MaxSize bounds one bundle (default 64 GiB).
	MaxSize int64

	mu   sync.Mutex
	busy map[string]bool
}

// Bundle states.
const (
	BundleUploading  = "uploading"
	BundleVerifying  = "verifying"
	BundleVerified   = "verified"
	BundleRejected   = "rejected"
	BundlePushing    = "pushing"
	BundlePushed     = "pushed"
	BundlePushFailed = "push-failed"
)

// BundleImage is an image of the bundle and where it went in the registry.
type BundleImage struct {
	bundle.Image
	Pushed *registry.Pushed `json:"pushed,omitempty"`
	Error  string           `json:"error,omitempty"`
	// Arch is the platform of an uploaded image archive.
	Arch string `json:"arch,omitempty"`
}

// BundleState is what the controller knows about one bundle.
type BundleState struct {
	ID string `json:"id"`
	// Kind is bundle (signed, default), image (a plain `docker save`
	// archive; its images go to the unverified namespace, plan §13b.3) or
	// extension (a .deb or an archive of an extension's files).
	Kind     string           `json:"kind,omitempty"`
	FileName string           `json:"file_name"`
	Size     int64            `json:"size"`
	Received int64            `json:"received"`
	Status   string           `json:"status"`
	Error    string           `json:"error,omitempty"`
	Manifest *bundle.Manifest `json:"manifest,omitempty"`
	Images   []BundleImage    `json:"images,omitempty"`
	// PGMajor and Packages belong to extension uploads: the major that
	// plain extension files were built for, and what the file held.
	PGMajor  int              `json:"pg_major,omitempty"`
	Packages []extpkg.Package `json:"packages,omitempty"`
	// Installed marks the bundle this controller was installed or updated
	// from: its images are in the registry, its files are not kept here.
	Installed bool      `json:"installed,omitempty"`
	Actor     string    `json:"actor"`
	Created   time.Time `json:"created"`
	Updated   time.Time `json:"updated"`
}

// PostgresMajor is the PostgreSQL major of the bundle's components (0 when unknown).
func (b *BundleState) PostgresMajor() int {
	if b.Manifest == nil {
		return 0
	}
	maj, _, _ := strings.Cut(b.Manifest.Components["postgres"], ".")
	n, _ := strconv.Atoi(maj)
	return n
}

var bundleIDRE = regexp.MustCompile(`^[a-f0-9]{16}$`)

func (b *Bundles) path(id string, parts ...string) string {
	return filepath.Join(append([]string{b.Dir, id}, parts...)...)
}

func (b *Bundles) load(id string) (*BundleState, error) {
	if !bundleIDRE.MatchString(id) {
		return nil, errors.New("no such bundle")
	}
	raw, err := os.ReadFile(b.path(id, "state.json"))
	if err != nil {
		return nil, errors.New("no such bundle")
	}
	var st BundleState
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, err
	}
	return &st, nil
}

func (b *Bundles) save(st *BundleState) error {
	st.Updated = time.Now().UTC()
	raw, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	tmp := b.path(st.ID, "state.json.tmp")
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, b.path(st.ID, "state.json"))
}

// claim marks a bundle busy (one upload chunk, verify or push at a time).
func (b *Bundles) claim(id string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.busy == nil {
		b.busy = map[string]bool{}
	}
	if b.busy[id] {
		return false
	}
	b.busy[id] = true
	return true
}

// finish saves the final state of a verify or push and ends its claim in
// one step, so a client that sees the new status can act on it at once.
func (b *Bundles) finish(st *BundleState) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.busy, st.ID)
	return b.save(st)
}

func (b *Bundles) release(id string) {
	b.mu.Lock()
	delete(b.busy, id)
	b.mu.Unlock()
}

// interrupted marks a verify or push that a controller restart cut off.
func (b *Bundles) interrupted(st *BundleState) {
	if st.Status != BundleVerifying && st.Status != BundlePushing {
		return
	}
	// Under the lock, and from disk: the job may have just finished (finish
	// saves its final state and ends the claim under the same lock).
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.busy[st.ID] {
		return
	}
	cur, err := b.load(st.ID)
	if err != nil {
		return
	}
	switch cur.Status {
	case BundleVerifying:
		cur.Status, cur.Error = BundleRejected, "verification was interrupted; verify again"
	case BundlePushing:
		cur.Status, cur.Error = BundlePushFailed, "the push was interrupted; push again"
	default:
		*st = *cur
		return
	}
	_ = b.save(cur)
	*st = *cur
}

// List returns every bundle, newest first.
func (b *Bundles) List() ([]*BundleState, error) {
	ents, err := os.ReadDir(b.Dir)
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	out := []*BundleState{}
	for _, e := range ents {
		if st, err := b.load(e.Name()); err == nil {
			b.interrupted(st)
			out = append(out, st)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Created.After(out[j].Created) })
	return out, nil
}

// BaseImageOf finds the pushed bundle image with this registry reference
// and returns the base image its bundle was built on.
func (b *Bundles) BaseImageOf(ref string) (string, bool) {
	l, _ := b.List()
	for _, st := range l {
		for _, im := range st.Images {
			if im.Pushed != nil && im.Pushed.Ref() == ref && st.Manifest != nil {
				return st.Manifest.Components["base_image"], true
			}
		}
	}
	return "", false
}

// PushInstalled pushes the images of an unpacked, already verified bundle
// and records the bundle as pushed, so clusters can be updated to it without
// uploading the file again. The installer runs it on the controller's host.
func (b *Bundles) PushInstalled(ctx context.Context, dir string, progress func(BundleImage)) (*BundleState, error) {
	raw, err := os.ReadFile(filepath.Join(dir, bundle.ManifestName))
	if err != nil {
		return nil, err
	}
	var m bundle.Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("%s: %w", bundle.ManifestName, err)
	}
	sum := sha256.Sum256(raw)
	st := &BundleState{ID: hex.EncodeToString(sum[:8]), FileName: m.Name + " " + m.Version, Status: BundlePushed,
		Manifest: &m, Installed: true, Actor: "installer", Created: time.Now().UTC()}
	for _, f := range m.Files {
		st.Size += f.Size
	}
	st.Received = st.Size
	if err := os.MkdirAll(b.path(st.ID, "tmp"), 0o700); err != nil {
		return nil, err
	}
	defer os.RemoveAll(b.path(st.ID, "tmp"))
	for _, im := range m.Images {
		p, err := b.pushFrom(ctx, dir, b.path(st.ID, "tmp"), im, m.Version)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", im.Ref, err)
		}
		bi := BundleImage{Image: im, Pushed: &p}
		st.Images = append(st.Images, bi)
		if progress != nil {
			progress(bi)
		}
	}
	return st, b.save(st)
}

func (b *Bundles) pushFrom(ctx context.Context, dir, tmp string, im bundle.Image, version string) (registry.Pushed, error) {
	repo, tag, err := registry.SplitRef(im.Ref)
	if err != nil {
		return registry.Pushed{}, err
	}
	a, err := registry.OpenArchive(filepath.Join(dir, filepath.FromSlash(im.File)), tmp)
	if err != nil {
		return registry.Pushed{}, err
	}
	defer a.Close()
	return b.Registry.PushKeeping(ctx, a, im.Ref, repo, tag, version)
}

func (s *Server) bundles(w http.ResponseWriter) *Bundles {
	if s.Bundles == nil || s.Bundles.Dir == "" {
		writeErr(w, http.StatusServiceUnavailable, errors.New("bundle storage is not configured"))
		return nil
	}
	return s.Bundles
}

func (s *Server) listBundles(w http.ResponseWriter, r *http.Request) {
	b := s.bundles(w)
	if b == nil {
		return
	}
	l, err := b.List()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, l)
}

func (s *Server) getBundle(w http.ResponseWriter, r *http.Request) {
	b := s.bundles(w)
	if b == nil {
		return
	}
	st, err := b.load(r.PathValue("id"))
	if err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	b.interrupted(st)
	writeJSON(w, http.StatusOK, st)
}

// createBundle starts an upload: {"file_name": "...", "size": N}.
func (s *Server) createBundle(w http.ResponseWriter, r *http.Request) {
	b := s.bundles(w)
	if b == nil {
		return
	}
	var req struct {
		FileName string `json:"file_name"`
		Size     int64  `json:"size"`
		Kind     string `json:"kind"`
		PGMajor  int    `json:"pg_major"`
	}
	if err := decodeBody(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	limit := b.MaxSize
	if limit <= 0 {
		limit = 64 << 30
	}
	if req.Size <= 0 || req.Size > limit {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("size must be between 1 byte and %d bytes", limit))
		return
	}
	name := filepath.Base(strings.TrimSpace(req.FileName))
	if name == "." || name == "/" || len(name) > 200 {
		name = "bundle.tar.zst"
	}
	if req.Kind != "" && req.Kind != "bundle" && req.Kind != "image" && req.Kind != "extension" {
		writeErr(w, http.StatusBadRequest, errors.New("kind must be bundle, image or extension"))
		return
	}
	if req.Kind == "extension" && !extensionUploadAllowed(w, r) {
		return
	}
	if req.Kind == "bundle" {
		req.Kind = ""
	}
	// The upload, its unpacked content and one image at a time lie here.
	if d := registryDisk(b.Dir); d != nil && int64(d.Size)-int64(d.Used) < req.Size*5/2 {
		writeErr(w, http.StatusInsufficientStorage, fmt.Errorf("%s has %d MB free and this upload needs about %d MB: delete bundles you no longer need, or give the disk more space",
			b.Dir, (int64(d.Size)-int64(d.Used))>>20, (req.Size*5/2)>>20+1))
		return
	}
	st := &BundleState{ID: newID(), Kind: req.Kind, PGMajor: req.PGMajor, FileName: name, Size: req.Size, Status: BundleUploading, Actor: actor(r), Created: time.Now().UTC()}
	if err := os.MkdirAll(b.path(st.ID), 0o700); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if err := os.WriteFile(b.path(st.ID, "upload.part"), nil, 0o600); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if err := b.save(st); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	_ = s.Store.Audit(r.Context(), st.Actor, "bundle.upload", st.ID, fmt.Sprintf("%s, %d bytes", name, req.Size))
	writeJSON(w, http.StatusCreated, st)
}

// uploadChunk appends one chunk: PUT /bundles/{id}/data?offset=N. A wrong
// offset answers 409 with the bytes received so far, so a client resumes there.
func (s *Server) uploadChunk(w http.ResponseWriter, r *http.Request) {
	b := s.bundles(w)
	if b == nil {
		return
	}
	id := r.PathValue("id")
	st, err := b.load(id)
	if err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	if st.Status != BundleUploading {
		writeErr(w, http.StatusConflict, fmt.Errorf("the bundle is %s, not uploading", st.Status))
		return
	}
	if !b.claim(id) {
		writeJSON(w, http.StatusConflict, map[string]any{"error": "another chunk is being written", "received": st.Received})
		return
	}
	defer b.release(id)
	off, err := strconv.ParseInt(r.URL.Query().Get("offset"), 10, 64)
	if err != nil || off != st.Received {
		writeJSON(w, http.StatusConflict, map[string]any{"error": "resume at the received offset", "received": st.Received})
		return
	}
	f, err := os.OpenFile(b.path(id, "upload.part"), os.O_WRONLY, 0o600)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	defer f.Close()
	// A failed earlier chunk may have left bytes past the recorded offset.
	if err := f.Truncate(off); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if _, err := f.Seek(off, io.SeekStart); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	n, err := io.Copy(f, io.LimitReader(r.Body, min(st.Size-off, 256<<20)+1))
	if err == nil {
		err = f.Sync()
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("write chunk: %w", err))
		return
	}
	if off+n > st.Size {
		_ = f.Truncate(off)
		writeErr(w, http.StatusRequestEntityTooLarge, fmt.Errorf("the chunk goes past the announced size of %d bytes", st.Size))
		return
	}
	st.Received = off + n
	if err := b.save(st); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"received": st.Received, "size": st.Size})
}

// verifyBundle checks the signature against the trusted keys and every
// file's size and sha256, extracting the verified files (plan §13: a bundle
// without a valid signature is refused). It runs in the background.
func (s *Server) verifyBundle(w http.ResponseWriter, r *http.Request) {
	b := s.bundles(w)
	if b == nil {
		return
	}
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	id := r.PathValue("id")
	st, err := b.load(id)
	if err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	if st.Status != BundleUploading && st.Status != BundleRejected {
		writeErr(w, http.StatusConflict, fmt.Errorf("the bundle is %s", st.Status))
		return
	}
	if st.Received != st.Size {
		writeErr(w, http.StatusConflict, fmt.Errorf("%d of %d bytes received; finish the upload first", st.Received, st.Size))
		return
	}
	if st.Kind == "image" {
		s.verifyImageArchive(w, b, st, actor(r), reason)
		return
	}
	if st.Kind == "extension" {
		s.importExtension(w, r, b, st, reason)
		return
	}
	if len(b.Keys) == 0 {
		writeErr(w, http.StatusFailedDependency, errors.New("no trusted bundle signing key is configured (serve -bundle-keys)"))
		return
	}
	if !b.claim(id) {
		writeErr(w, http.StatusConflict, errors.New("the bundle is busy"))
		return
	}
	st.Status, st.Error = BundleVerifying, ""
	if err := b.save(st); err != nil {
		b.release(id)
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	who := actor(r)
	reply := *st // the check below changes st
	go func() {
		content := b.path(id, "content")
		os.RemoveAll(content)
		m, err := bundle.Verify(b.path(id, "upload.part"), b.Keys, content)
		if err == nil && m.Arch == "" {
			err = errors.New("the manifest names no architecture")
		}
		if err != nil {
			os.RemoveAll(content)
			st.Status, st.Error = BundleRejected, err.Error()
			_ = b.finish(st)
			_ = s.Store.Audit(context.Background(), who, "bundle.reject", id, err.Error())
			return
		}
		os.Remove(b.path(id, "upload.part")) // the verified content is kept instead
		st.Status, st.Manifest, st.Images = BundleVerified, m, nil
		for _, im := range m.Images {
			st.Images = append(st.Images, BundleImage{Image: im})
		}
		_ = b.finish(st)
		_ = s.Store.Audit(context.Background(), who, "bundle.verify", id,
			fmt.Sprintf("%s %s (%s), %d images, key %s: %s", m.Name, m.Version, m.Arch, len(m.Images), m.KeyID, reason))
	}()
	writeJSON(w, http.StatusAccepted, reply)
}

// pushBundle pushes every image of a verified bundle into the registry,
// keeping its repository and tag; the manifest digests are recorded so the
// cluster spec can pin them. It runs in the background.
func (s *Server) pushBundle(w http.ResponseWriter, r *http.Request) {
	b := s.bundles(w)
	if b == nil {
		return
	}
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	if b.Registry == nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("no registry is configured (serve -registry-url)"))
		return
	}
	id := r.PathValue("id")
	st, err := b.load(id)
	if err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	if st.Status != BundleVerified && st.Status != BundlePushFailed && st.Status != BundlePushed {
		writeErr(w, http.StatusConflict, fmt.Errorf("the bundle is %s; verify it first", st.Status))
		return
	}
	if st.Installed {
		writeErr(w, http.StatusConflict, errors.New("the installer already pushed this bundle's images"))
		return
	}
	if len(st.Images) == 0 {
		writeErr(w, http.StatusUnprocessableEntity, errors.New("the bundle carries no image"))
		return
	}
	if !b.claim(id) {
		writeErr(w, http.StatusConflict, errors.New("the bundle is busy"))
		return
	}
	st.Status, st.Error = BundlePushing, ""
	if err := b.save(st); err != nil {
		b.release(id)
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	who := actor(r)
	go func() {
		ctx := context.Background()
		var failed []string
		for i := range st.Images {
			im := &st.Images[i]
			p, err := s.pushImage(ctx, b, id, im.Image)
			if err != nil {
				im.Error, im.Pushed = err.Error(), nil
				failed = append(failed, im.Ref)
			} else {
				im.Error, im.Pushed = "", &p
			}
			_ = b.save(st)
		}
		st.Status = BundlePushed
		detail := fmt.Sprintf("%d images pushed: %s", len(st.Images), reason)
		if len(failed) > 0 {
			st.Status, st.Error = BundlePushFailed, "failed: "+strings.Join(failed, ", ")
			detail = st.Error
		}
		_ = b.finish(st)
		_ = s.Store.Audit(ctx, who, "bundle.push", id, detail)
	}()
	writeJSON(w, http.StatusAccepted, st)
}

func (s *Server) pushImage(ctx context.Context, b *Bundles, id string, im bundle.Image) (registry.Pushed, error) {
	repo, tag, err := registry.SplitRef(im.Ref)
	if err != nil {
		return registry.Pushed{}, err
	}
	if st, _ := b.load(id); st != nil && st.Kind == "image" {
		repo = registry.UnverifiedPrefix + strings.TrimPrefix(repo, registry.UnverifiedPrefix)
	}
	tmp := b.path(id, "tmp")
	if err := os.MkdirAll(tmp, 0o700); err != nil {
		return registry.Pushed{}, err
	}
	defer os.RemoveAll(tmp)
	a, err := registry.OpenArchive(b.path(id, "content", filepath.FromSlash(im.File)), tmp)
	if err != nil {
		return registry.Pushed{}, err
	}
	defer a.Close()
	done, err := s.registry.gate.write(ctx)
	if err != nil {
		return registry.Pushed{}, err
	}
	defer done()
	var p registry.Pushed
	if st, _ := b.load(id); st != nil && st.Manifest != nil {
		p, err = b.Registry.PushKeeping(ctx, a, im.Ref, repo, tag, st.Manifest.Version)
	} else {
		p, err = b.Registry.Push(ctx, a, im.Ref, repo, tag)
	}
	if err != nil {
		return p, err
	}
	if im.Digest != "" && im.Digest != p.ConfigDigest && im.Digest != p.Digest {
		// Docker with the containerd image store reports the manifest of
		// the original image, not its config; the bundle's sha256 already
		// covers the archive, so this is informational.
		p.Note = "the bundle names image " + im.Digest
	}
	return p, nil
}

// deleteBundle removes a bundle's files (images already in the registry stay).
func (s *Server) deleteBundle(w http.ResponseWriter, r *http.Request) {
	b := s.bundles(w)
	if b == nil {
		return
	}
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	id := r.PathValue("id")
	st, err := b.load(id)
	if err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	if !b.claim(id) {
		writeErr(w, http.StatusConflict, errors.New("the bundle is busy"))
		return
	}
	defer b.release(id)
	if err := os.RemoveAll(b.path(id)); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "bundle.delete", id, st.FileName+": "+reason)
	writeJSON(w, http.StatusOK, map[string]string{"deleted": id})
}
