package registry

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/nos486/pgforge/internal/extpkg"
)

// PostgreSQL images with added extension packages: the layers of a base
// image plus one layer per package, put together in the registry without
// Docker and without moving the base image's data. The labels record what
// was added, so the packages can be moved to another base image later.

// Labels of images with added packages, and of the package images.
const (
	LabelBase     = "io.pgforge.ext.base"     // repo:tag@digest of the image underneath
	LabelPackages = "io.pgforge.ext.packages" // JSON list of extpkg.Package
	LabelPackage  = "io.pgforge.ext.package"  // JSON extpkg.Package, on a package image
)

// PackagePrefix is the namespace of package images: one layer each, the
// library of everything that was downloaded or uploaded.
const PackagePrefix = "pgforge/ext/"

// maxLayers stays under the limit of overlay file systems (128).
const maxLayers = 120

const (
	mediaDockerManifest = "application/vnd.docker.distribution.manifest.v2+json"
	mediaDockerLayer    = "application/vnd.docker.image.rootfs.diff.tar.gzip"
)

// PGImage is an image of the registry with what was added to it.
type PGImage struct {
	Repo, Tag, Digest string
	Arch              string
	// Base is the image underneath ("" for an image nothing was added to).
	Base     string
	Packages []extpkg.Package

	manifest ociManifest
	config   map[string]any
	labels   map[string]string
}

// Ref is repo:tag@digest.
func (p *PGImage) Ref() string { return p.Repo + ":" + p.Tag + "@" + p.Digest }

// ConfigDigest is the digest of the image's configuration, which Docker's
// classic image store uses as the image ID.
func (p *PGImage) ConfigDigest() string { return p.manifest.Config.Digest }

// BaseRef is the reference of the image underneath (its own without packages).
func (p *PGImage) BaseRef() string {
	if p.Base != "" {
		return p.Base
	}
	return p.Ref()
}

// Label returns a label of the image.
func (p *PGImage) Label(k string) string { return p.labels[k] }

// baseLayers are the layers without the added packages.
func (p *PGImage) baseLayers() []descriptor {
	return p.manifest.Layers[:len(p.manifest.Layers)-len(p.Packages)]
}

// BaseKey identifies the content of the image underneath.
func (p *PGImage) BaseKey() string {
	h := sha256.New()
	for _, l := range p.baseLayers() {
		fmt.Fprintln(h, l.Digest)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// Open reads the manifest and configuration of an image reference. A
// reference with a digest is read by it.
func (c *Client) Open(ctx context.Context, ref string) (*PGImage, error) {
	repo, tag, err := SplitRef(ref)
	if err != nil {
		return nil, err
	}
	at := tag
	if _, d, ok := strings.Cut(ref, "@"); ok {
		at = d
	}
	b, d, _, err := c.manifest(ctx, repo, at)
	if err != nil {
		return nil, err
	}
	if at != tag && d != at {
		return nil, fmt.Errorf("%s: the registry answered with digest %s", ref, d)
	}
	return parseImage(ref, repo, tag, d, b, func(digest string) ([]byte, error) {
		var raw json.RawMessage
		_, err := c.getJSON(ctx, "/v2/"+repo+"/blobs/"+digest, &raw)
		return raw, err
	})
}

// parseImage reads an image from its manifest and configuration.
func parseImage(ref, repo, tag, digest string, manifest []byte, config func(digest string) ([]byte, error)) (*PGImage, error) {
	p := &PGImage{Repo: repo, Tag: tag, Digest: digest}
	if err := json.Unmarshal(manifest, &p.manifest); err != nil {
		return nil, fmt.Errorf("manifest of %s: %w", ref, err)
	}
	if p.manifest.Config.Digest == "" || len(p.manifest.Layers) == 0 {
		return nil, fmt.Errorf("%s is not a single-platform image", ref)
	}
	raw, err := config(p.manifest.Config.Digest)
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(raw, &p.config); err != nil {
		return nil, fmt.Errorf("configuration of %s: %w", ref, err)
	}
	p.Arch, _ = p.config["architecture"].(string)
	p.labels = map[string]string{}
	if cc, ok := p.config["config"].(map[string]any); ok {
		if l, ok := cc["Labels"].(map[string]any); ok {
			for k, v := range l {
				p.labels[k], _ = v.(string)
			}
		}
	}
	if v := p.labels[LabelPackages]; v != "" {
		if err := json.Unmarshal([]byte(v), &p.Packages); err != nil {
			return nil, fmt.Errorf("%s: package list: %w", ref, err)
		}
		p.Base = p.labels[LabelBase]
	}
	// The labels must describe the topmost layers, in order.
	n := len(p.manifest.Layers) - len(p.Packages)
	if n < 1 || len(p.diffIDs()) != len(p.manifest.Layers) {
		return nil, fmt.Errorf("%s: the package list does not match the layers", ref)
	}
	for i, x := range p.Packages {
		if p.manifest.Layers[n+i].Digest != x.Digest {
			return nil, fmt.Errorf("%s: the package list does not match the layers", ref)
		}
	}
	return p, nil
}

func (p *PGImage) diffIDs() []any {
	fs, _ := p.config["rootfs"].(map[string]any)
	ids, _ := fs["diff_ids"].([]any)
	return ids
}

// verified closes a blob only if it was read to its end and has its digest.
type verified struct {
	io.Reader
	body   io.Closer
	h      hash.Hash
	digest string
}

func (v *verified) Close() error {
	v.body.Close()
	if got := "sha256:" + hex.EncodeToString(v.h.Sum(nil)); got != v.digest {
		return fmt.Errorf("blob %s has the wrong content", v.digest)
	}
	return nil
}

// Profile reads the image underneath (not the added packages).
func (c *Client) Profile(ctx context.Context, p *PGImage) (*extpkg.Profile, error) {
	prof, err := extpkg.ReadProfile(c.baseReader(ctx, p))
	if err != nil {
		return nil, fmt.Errorf("%s:%s: %w", p.Repo, p.Tag, err)
	}
	prof.Image, prof.Arch = p.BaseRef(), p.Arch
	_, _ = fmt.Sscan(p.labels["io.pgforge.pg-major"], &prof.PGMajor)
	return prof, nil
}

// KeepTimescale makes a package of the TimescaleDB libraries of one version in
// the image underneath, for databases that still use them with a newer image.
func (c *Client) KeepTimescale(ctx context.Context, p *PGImage, major int, version, dir string) (*extpkg.Built, error) {
	b, err := extpkg.KeepTimescale(c.baseReader(ctx, p), major, version, p.Arch, dir)
	if err != nil {
		return nil, fmt.Errorf("%s:%s: %w", p.Repo, p.Tag, err)
	}
	return b, nil
}

// baseReader opens the layers of the image underneath one after the other.
func (c *Client) baseReader(ctx context.Context, p *PGImage) func() (io.ReadCloser, error) {
	layers := p.baseLayers()
	i := 0
	return func() (io.ReadCloser, error) {
		if i == len(layers) {
			return nil, io.EOF
		}
		l := layers[i]
		i++
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url("/v2/"+p.Repo+"/blobs/"+l.Digest), nil)
		if err != nil {
			return nil, err
		}
		resp, err := c.do(req)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode != http.StatusOK {
			defer resp.Body.Close()
			return nil, failure(resp, "GET layer")
		}
		h := sha256.New()
		return &verified{Reader: io.TeeReader(resp.Body, h), body: resp.Body, h: h, digest: l.Digest}, nil
	}
}

// Composed is an image that was put together but not stored yet.
type Composed struct {
	Pushed
	Packages []extpkg.Package

	base     *PGImage
	config   []byte
	manifest []byte
	media    string
}

// tagExt marks the tags of images with added packages.
const tagExt = "-ext-"

// Compose puts packages (which must be in the library) on top of the image
// underneath p. Without packages it is that image again. Nothing is
// written; the result is the same for the same input.
func (p *PGImage) Compose(pkgs []extpkg.Package) (*Composed, error) {
	n := len(p.baseLayers())
	if n+len(pkgs) > maxLayers {
		return nil, fmt.Errorf("the image would have %d layers; at most %d work", n+len(pkgs), maxLayers)
	}
	cfg := map[string]any{}
	raw, err := json.Marshal(p.config)
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(raw, &cfg); err != nil { // a deep copy
		return nil, err
	}
	rootfs, _ := cfg["rootfs"].(map[string]any)
	ids := append([]any(nil), p.diffIDs()[:n]...)
	m := p.manifest
	m.Layers = append([]descriptor(nil), p.baseLayers()...)
	media := MediaLayerGzip
	if m.MediaType == mediaDockerManifest {
		media = mediaDockerLayer
	}
	hist, _ := cfg["history"].([]any)
	if len(hist) >= len(p.Packages) {
		hist = append([]any(nil), hist[:len(hist)-len(p.Packages)]...)
	}
	sum := sha256.New()
	for _, x := range pkgs {
		if x.Digest == "" || x.DiffID == "" {
			return nil, fmt.Errorf("package %s has no layer", x.ID())
		}
		if x.Arch != "all" && x.Arch != p.Arch {
			return nil, fmt.Errorf("package %s is for %s and the image for %s", x.ID(), x.Arch, p.Arch)
		}
		m.Layers = append(m.Layers, descriptor{MediaType: media, Digest: x.Digest, Size: x.Size})
		ids = append(ids, x.DiffID)
		if hist != nil {
			hist = append(hist, map[string]any{"created_by": "pgforge extension add " + x.ID()})
		}
		fmt.Fprintln(sum, x.Digest)
	}
	rootfs["diff_ids"] = ids
	if hist != nil {
		cfg["history"] = hist
	}
	cc, _ := cfg["config"].(map[string]any)
	if cc == nil {
		cc = map[string]any{}
		cfg["config"] = cc
	}
	labels, _ := cc["Labels"].(map[string]any)
	if labels == nil {
		labels = map[string]any{}
		cc["Labels"] = labels
	}
	tag := p.Tag
	if i := strings.Index(tag, tagExt); i > 0 && p.Base != "" {
		tag = tag[:i]
	}
	delete(labels, LabelBase)
	delete(labels, LabelPackages)
	if len(pkgs) > 0 {
		list, err := json.Marshal(pkgs)
		if err != nil {
			return nil, err
		}
		labels[LabelBase], labels[LabelPackages] = p.BaseRef(), string(list)
		// Eight hex digits of the packages; the base tag keeps its own name.
		fmt.Fprintln(sum, p.BaseKey())
		tag = tag[:min(len(tag), 110)] + tagExt + hex.EncodeToString(sum.Sum(nil))[:8]
	}
	c := &Composed{Packages: pkgs, base: p, media: m.MediaType}
	if c.media == "" {
		c.media = MediaManifest
	}
	if c.config, err = json.Marshal(cfg); err != nil {
		return nil, err
	}
	m.Config.Digest, m.Config.Size = digestOf(c.config), int64(len(c.config))
	if c.manifest, err = json.Marshal(m); err != nil {
		return nil, err
	}
	c.Pushed = Pushed{Repo: p.Repo, Tag: tag, Digest: digestOf(c.manifest), ConfigDigest: m.Config.Digest, Layers: len(m.Layers)}
	for _, l := range m.Layers {
		c.Size += l.Size
	}
	if len(pkgs) == 0 {
		// Back to the plain image: use it if the registry still has it.
		if repo, t, err := SplitRef(p.BaseRef()); err == nil {
			c.Repo, c.Tag = repo, t
			if _, d, ok := strings.Cut(p.BaseRef(), "@"); ok {
				c.Digest = d
			}
		}
	}
	return c, nil
}

// PutComposed stores a composed image. Its layers are already in the
// registry: the base image's in the same repository, the packages' in the library.
func (c *Client) PutComposed(ctx context.Context, x *Composed) error {
	if len(x.Packages) == 0 {
		d, err := c.ManifestDigest(ctx, x.Repo, x.Tag)
		if err != nil {
			return err
		}
		if d == x.Digest {
			return nil
		}
		if _, _, _, err := c.manifest(ctx, x.Repo, x.Digest); err == nil {
			return nil // the tag moved on; the digest is still there
		}
		x.Tag, x.Digest = x.Tag+"-restored", digestOf(x.manifest)
	}
	for _, p := range x.Packages {
		if err := c.mount(ctx, x.Repo, packageRepo(p), p.Digest); err != nil {
			return fmt.Errorf("package %s: %w", p.ID(), err)
		}
	}
	if _, err := c.putBlobBytes(ctx, x.Repo, x.config); err != nil {
		return err
	}
	return c.putManifestAs(ctx, x.Repo, x.Tag, x.media, x.manifest)
}

func packageRepo(p extpkg.Package) string {
	n := strings.NewReplacer("+", "-plus-", "~", "-").Replace(strings.ToLower(p.Name))
	for strings.Contains(n, "--") {
		n = strings.ReplaceAll(n, "--", "-")
	}
	return PackagePrefix + strings.Trim(n, "-.")
}

func packageTag(p extpkg.Package) string {
	v := []byte(p.Version)
	for i, ch := range v {
		if !(ch >= '0' && ch <= '9' || ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch == '.' || ch == '-') {
			v[i] = '_'
		}
	}
	return fmt.Sprintf("v%s-%s-%s", v[:min(len(v), 90)], p.Arch, strings.TrimPrefix(p.Digest, "sha256:")[:12])
}

// PutPackage adds a built package to the library.
func (c *Client) PutPackage(ctx context.Context, b *extpkg.Built, created string) error {
	repo, tag := packageRepo(b.Package), packageTag(b.Package)
	if !repoRE.MatchString(repo) || !tagRE.MatchString(tag) {
		return fmt.Errorf("invalid package %s", b.ID())
	}
	if _, err := os.Stat(b.LayerPath); err != nil {
		return err
	}
	if _, err := c.putBlob(ctx, repo, blobDigest{b.Digest, b.Size}, b.LayerPath); err != nil {
		return fmt.Errorf("package %s: %w", b.ID(), err)
	}
	meta, err := json.Marshal(b.Package)
	if err != nil {
		return err
	}
	arch := b.Arch
	if arch == "all" {
		arch = "amd64" // an image needs one; the label says all
	}
	cfg, err := json.Marshal(map[string]any{"architecture": arch, "os": "linux", "created": created,
		"config": map[string]any{"Labels": map[string]string{LabelPackage: string(meta)}},
		"rootfs": map[string]any{"type": "layers", "diff_ids": []string{b.DiffID}}})
	if err != nil {
		return err
	}
	if _, err := c.putBlobBytes(ctx, repo, cfg); err != nil {
		return err
	}
	body, err := json.Marshal(ociManifest{SchemaVersion: 2, MediaType: MediaManifest,
		Config: descriptor{MediaType: MediaConfig, Digest: digestOf(cfg), Size: int64(len(cfg))},
		Layers: []descriptor{{MediaType: MediaLayerGzip, Digest: b.Digest, Size: b.Size}}})
	if err != nil {
		return err
	}
	return c.putManifest(ctx, repo, tag, body)
}

// Packages lists the library.
func (c *Client) Packages(ctx context.Context) ([]extpkg.Package, error) {
	repos, err := c.Repositories(ctx)
	if err != nil {
		return nil, err
	}
	out := []extpkg.Package{}
	var bad []error
	for _, repo := range repos {
		if !strings.HasPrefix(repo, PackagePrefix) {
			continue
		}
		tags, err := c.Tags(ctx, repo)
		if err != nil {
			return nil, err
		}
		for _, t := range tags {
			p, err := c.packageOf(ctx, repo, t)
			if err != nil {
				bad = append(bad, fmt.Errorf("%s:%s: %w", repo, t, err))
				continue
			}
			out = append(out, p)
		}
	}
	return out, errors.Join(bad...)
}

func (c *Client) packageOf(ctx context.Context, repo, tag string) (extpkg.Package, error) {
	var p extpkg.Package
	b, _, _, err := c.manifest(ctx, repo, tag)
	if err != nil {
		return p, err
	}
	var m ociManifest
	if err := json.Unmarshal(b, &m); err != nil {
		return p, err
	}
	var cfg struct {
		Config struct {
			Labels map[string]string `json:"Labels"`
		} `json:"config"`
	}
	if _, err := c.getJSON(ctx, "/v2/"+repo+"/blobs/"+m.Config.Digest, &cfg); err != nil {
		return p, err
	}
	if err := json.Unmarshal([]byte(cfg.Config.Labels[LabelPackage]), &p); err != nil {
		return p, errors.New("not an extension package")
	}
	if len(m.Layers) != 1 || m.Layers[0].Digest != p.Digest {
		return p, errors.New("the package's layer does not match its description")
	}
	return p, nil
}
