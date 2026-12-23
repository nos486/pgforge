package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/registry"
	"github.com/nos486/pgforge/internal/spec"
)

// Copies of the images with added extensions. Such an image exists only in
// the controller's registry: the controller backup holds the desired state
// that names it, and a bundle brings back the image underneath, but nothing
// has the added packages. So the servers that keep the controller backups
// also keep the packages of their cluster's image, and a controller whose
// registry lacks the image puts it back from there.

// imageVault is an agent that keeps images with added extensions.
type imageVault interface {
	PutControllerImage(ctx context.Context, im agent.ControllerImage, layer func(digest string) (io.ReadCloser, error)) error
	ControllerImages(ctx context.Context) ([]agent.ControllerImage, error)
	ControllerBlob(ctx context.Context, digest string) (io.ReadCloser, error)
}

// ImageCopy is the state of the copies of one cluster's image.
type ImageCopy struct {
	Cluster  string            `json:"cluster"`
	Image    string            `json:"image"`
	Packages []string          `json:"packages"`
	Nodes    map[string]string `json:"nodes"` // node -> "ok" or the error
	SyncedAt string            `json:"synced_at,omitempty"`
	// Error says why the image cannot be read or put back.
	Error string `json:"error,omitempty"`
}

type imageCopies struct {
	mu     sync.Mutex
	status map[string]*ImageCopy
	next   map[string]time.Time // when an unfinished copy is tried again
}

func (v *imageCopies) all() []ImageCopy {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := []ImageCopy{}
	for _, c := range v.status {
		if len(c.Packages) > 0 || c.Error != "" {
			out = append(out, *c)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Cluster < out[j].Cluster })
	return out
}

// due reports whether the cluster's image needs a look now.
func (v *imageCopies) due(cluster, image string, now time.Time) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	prev := v.status[cluster]
	return prev == nil || prev.Image != image || !now.Before(v.next[cluster])
}

func (v *imageCopies) set(c *ImageCopy, next time.Time) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.status == nil {
		v.status, v.next = map[string]*ImageCopy{}, map[string]time.Time{}
	}
	v.status[c.Cluster], v.next[c.Cluster] = c, next
}

func (v *imageCopies) keep(clusters []string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	for name := range v.status {
		if !slices.Contains(clusters, name) {
			delete(v.status, name)
			delete(v.next, name)
		}
	}
}

// How soon the image of a cluster is looked at again: complete, with a server
// that could not take its copy, and missing in the registry.
const (
	imageRecheck = 24 * time.Hour
	imageRetry   = 10 * time.Minute
	imageMissing = 30 * time.Second
)

// SyncExtensionImages copies the image of every cluster that has added
// extensions to the servers that keep the controller backups, and puts back
// the images the registry lost.
func (s *Server) SyncExtensionImages(ctx context.Context) {
	if s.Connect == nil || s.Bundles == nil || s.Bundles.Registry == nil {
		return
	}
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		s.Log.Warn("copies of extension images", "err", err)
		return
	}
	var names []string
	for _, row := range rows {
		names = append(names, row.Name)
		c, _, _, err := s.storedCluster(ctx, row.Name)
		if err != nil || c.Images.Postgres == "" || !s.images.due(c.Name, c.Images.Postgres, time.Now()) {
			continue
		}
		st := &ImageCopy{Cluster: c.Name, Image: c.Images.Postgres, Packages: []string{}, Nodes: map[string]string{}}
		wait, err := s.syncExtensionImage(ctx, c, st)
		if err != nil {
			st.Error = err.Error()
			s.Log.Warn("copies of extension images", "cluster", c.Name, "err", err)
		}
		s.images.set(st, time.Now().Add(wait))
	}
	s.images.keep(names)
}

func (s *Server) syncExtensionImage(ctx context.Context, c *spec.Cluster, st *ImageCopy) (time.Duration, error) {
	reg := s.Bundles.Registry
	added, pkgs, err := reg.Added(ctx, c.Images.Postgres)
	if errors.Is(err, registry.ErrNotFound) {
		if !strings.Contains(c.Images.Postgres, "-ext-") {
			return imageRetry, nil // a bundle's image; its import brings it
		}
		if err := s.restoreExtensionImage(ctx, c); err != nil {
			return imageMissing, err
		}
		added, pkgs, err = reg.Added(ctx, c.Images.Postgres)
	}
	if err != nil {
		return imageRetry, err
	}
	if added == nil {
		return imageRecheck, nil
	}
	raw, err := json.Marshal(added)
	if err != nil {
		return imageRetry, err
	}
	im := agent.ControllerImage{Cluster: c.Name, Image: raw, Blobs: []string{}}
	for _, p := range pkgs {
		if !slices.Contains(im.Blobs, p.Digest) {
			im.Blobs = append(im.Blobs, p.Digest)
		}
		st.Packages = append(st.Packages, p.ID())
	}
	conn, err := s.Connect(c)
	if err != nil {
		return imageRetry, err
	}
	repo, _, _ := registry.SplitRef(added.Ref)
	wait := imageRecheck
	for _, name := range backupTargets(c) {
		st.Nodes[name] = "ok"
		n, ok := conn.Nodes[name].(imageVault)
		if !ok {
			st.Nodes[name], wait = "the agent cannot keep images", imageRetry
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, 15*time.Minute)
		err := n.PutControllerImage(cctx, im, func(d string) (io.ReadCloser, error) { return reg.Layer(cctx, repo, d) })
		cancel()
		if err != nil {
			st.Nodes[name], wait = err.Error(), imageRetry
		}
	}
	st.SyncedAt = time.Now().UTC().Format(time.RFC3339)
	return wait, nil
}

// restoreExtensionImage puts the cluster's image back into the registry from
// a server that keeps it. Everything is checked against the digest in the
// desired state, so a server cannot slip in another image.
func (s *Server) restoreExtensionImage(ctx context.Context, c *spec.Cluster) error {
	conn, err := s.Connect(c)
	if err != nil {
		return err
	}
	var problems []string
	for _, sv := range c.Servers {
		n, ok := conn.Nodes[sv.Name].(imageVault)
		if !ok {
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		l, err := n.ControllerImages(cctx)
		cancel()
		if err != nil {
			problems = append(problems, sv.Name+": "+err.Error())
			continue
		}
		for _, im := range l {
			var a registry.Added
			if im.Cluster != c.Name || json.Unmarshal(im.Image, &a) != nil || !sameImage(a.Ref, c.Images.Postgres) {
				continue
			}
			a.Ref = c.Images.Postgres
			cctx, cancel := context.WithTimeout(ctx, 15*time.Minute)
			done, err := s.registry.gate.write(cctx)
			if err != nil {
				cancel()
				return err
			}
			pkgs, err := s.Bundles.Registry.PutAdded(cctx, &a, func(d string) (io.ReadCloser, error) { return n.ControllerBlob(cctx, d) })
			done()
			cancel()
			if errors.Is(err, registry.ErrNoBase) {
				return fmt.Errorf("the image with the added extensions can be put back once the bundle with its PostgreSQL image is imported again: %w", err)
			}
			if err != nil {
				problems = append(problems, sv.Name+": "+err.Error())
				continue
			}
			var ids []string
			for _, p := range pkgs {
				ids = append(ids, p.ID())
			}
			s.Log.Info("image with added extensions put back", "cluster", c.Name, "image", c.Images.Postgres, "from", sv.Name)
			return s.Store.Audit(ctx, "scheduler", "extension.image.restore", c.Name, fmt.Sprintf("%s from %s: %s", c.Images.Postgres, sv.Name, strings.Join(ids, ", ")))
		}
	}
	msg := "the registry lacks the image with the added extensions and no server keeps a copy"
	if len(problems) > 0 {
		msg += " (" + strings.Join(problems, "; ") + ")"
	}
	return errors.New(msg)
}

// sameImage compares two references by repository and digest.
func sameImage(a, b string) bool {
	ra, _, erra := registry.SplitRef(a)
	rb, _, errb := registry.SplitRef(b)
	_, da, _ := strings.Cut(a, "@")
	_, db, _ := strings.Cut(b, "@")
	return erra == nil && errb == nil && ra == rb && da != "" && da == db
}

// ExtensionImageLoop runs SyncExtensionImages every interval.
func (s *Server) ExtensionImageLoop(ctx context.Context, every time.Duration) {
	if every <= 0 || s.Connect == nil {
		return
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		s.SyncExtensionImages(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
