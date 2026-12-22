// Package registry pushes container images into the controller's internal
// registry (plan §13b) without a Docker daemon: it reads a `docker save`
// archive (plain, gzip or zstd) and speaks the Docker Registry HTTP API v2.
// Images are pushed as OCI manifests with gzip layers, so the result is the
// same on every push of the same archive.
package registry

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"
)

// OCI media types used for everything this package pushes.
const (
	MediaManifest  = "application/vnd.oci.image.manifest.v1+json"
	MediaConfig    = "application/vnd.oci.image.config.v1+json"
	MediaLayerGzip = "application/vnd.oci.image.layer.v1.tar+gzip"
	MediaLayerZstd = "application/vnd.oci.image.layer.v1.tar+zstd"
)

// Client talks to one registry.
type Client struct {
	// Base is the registry root, e.g. https://registry.pgforge.local:5000.
	Base string
	HTTP *http.Client
	// Username and Password, when set, are sent as basic auth.
	Username, Password string
}

// Pushed is one image in the registry.
type Pushed struct {
	Repo string `json:"repo"`
	Tag  string `json:"tag"`
	// Digest is the manifest digest; Ref pins repo:tag to it.
	Digest string `json:"digest"`
	// ConfigDigest is the image ID Docker shows for the image.
	ConfigDigest string `json:"config_digest"`
	Size         int64  `json:"size"`
	Layers       int    `json:"layers"`
	Uploaded     int    `json:"uploaded"` // blobs that were not in the registry yet
	Note         string `json:"note,omitempty"`
}

// Ref is repo:tag@digest, the reference a spec pins (relative to the registry).
func (p Pushed) Ref() string { return p.Repo + ":" + p.Tag + "@" + p.Digest }

var (
	repoRE   = regexp.MustCompile(`^[a-z0-9]+(?:[._-][a-z0-9]+)*(?:/[a-z0-9]+(?:[._-][a-z0-9]+)*)*$`)
	notTagRE = regexp.MustCompile(`[^A-Za-z0-9._-]+`)
	tagRE    = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}$`)
)

// SplitRef turns an image reference into repository and tag. A registry
// host in front (a first component with a dot or a colon, or localhost) and
// a digest are dropped; a missing tag is "latest".
func SplitRef(ref string) (repo, tag string, err error) {
	r, _, _ := strings.Cut(ref, "@")
	if first, rest, ok := strings.Cut(r, "/"); ok && (strings.ContainsAny(first, ".:") || first == "localhost") {
		r = rest
	}
	repo, tag = r, "latest"
	if i := strings.LastIndex(r, ":"); i > strings.LastIndex(r, "/") {
		repo, tag = r[:i], r[i+1:]
	}
	if !repoRE.MatchString(repo) || !tagRE.MatchString(tag) {
		return "", "", fmt.Errorf("invalid image reference %q", ref)
	}
	return repo, tag, nil
}

// Archive is a `docker save` archive unpacked into a directory.
type Archive struct {
	dir      string
	manifest []saveManifest
}

type saveManifest struct {
	Config   string   `json:"Config"`
	RepoTags []string `json:"RepoTags"`
	Layers   []string `json:"Layers"`
}

// OpenArchive unpacks a `docker save` archive (.tar, .tar.gz or .tar.zst,
// detected from its first bytes) into a temporary directory under tmp.
// Close removes it.
func OpenArchive(file, tmp string) (*Archive, error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	rd, err := decompress(bufio.NewReaderSize(f, 1<<20))
	if err != nil {
		return nil, err
	}
	defer rd.Close()
	dir, err := os.MkdirTemp(tmp, "image-")
	if err != nil {
		return nil, err
	}
	a := &Archive{dir: dir}
	if err := a.unpack(rd); err != nil {
		a.Close()
		return nil, err
	}
	b, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		a.Close()
		return nil, errors.New("not a docker save archive: manifest.json is missing")
	}
	if err := json.Unmarshal(b, &a.manifest); err != nil || len(a.manifest) == 0 {
		a.Close()
		return nil, errors.New("not a docker save archive: manifest.json lists no image")
	}
	return a, nil
}

// Close removes the unpacked files.
func (a *Archive) Close() error { return os.RemoveAll(a.dir) }

// Tags lists the repo:tag names the archive carries.
func (a *Archive) Tags() []string {
	var out []string
	for _, m := range a.manifest {
		out = append(out, m.RepoTags...)
	}
	return out
}

type readCloser struct {
	io.Reader
	close func()
}

func (r readCloser) Close() error { r.close(); return nil }

func decompress(br *bufio.Reader) (io.ReadCloser, error) {
	head, _ := br.Peek(4)
	switch {
	case bytes.HasPrefix(head, []byte{0x1f, 0x8b}):
		zr, err := gzip.NewReader(br)
		if err != nil {
			return nil, err
		}
		return readCloser{zr, func() { zr.Close() }}, nil
	case bytes.Equal(head, []byte{0x28, 0xb5, 0x2f, 0xfd}):
		zr, err := zstd.NewReader(br)
		if err != nil {
			return nil, err
		}
		return readCloser{zr, zr.Close}, nil
	}
	return readCloser{br, func() {}}, nil
}

func (a *Archive) unpack(r io.Reader) error {
	tr := tar.NewReader(r)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read archive: %w", err)
		}
		name := path.Clean(strings.TrimPrefix(hdr.Name, "./"))
		if name == "." || strings.HasPrefix(name, "/") || name == ".." || strings.HasPrefix(name, "../") {
			return fmt.Errorf("archive: unsafe path %q", hdr.Name)
		}
		// Symlinks (old layer/<id>/layer.tar links) and directories are not needed:
		// manifest.json names the real files.
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		target := filepath.Join(a.dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
			return err
		}
		out, err := os.OpenFile(target, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		_, err = io.Copy(out, tr)
		if cerr := out.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return err
		}
	}
}

// file returns the unpacked file a manifest entry names, resolving a
// legacy layer symlink target that the archive stored as a regular file.
func (a *Archive) file(name string) (string, error) {
	c := path.Clean(name)
	if strings.HasPrefix(c, "/") || strings.HasPrefix(c, "../") || c == ".." {
		return "", fmt.Errorf("archive: unsafe path %q", name)
	}
	p := filepath.Join(a.dir, filepath.FromSlash(c))
	st, err := os.Stat(p)
	if err != nil {
		return "", fmt.Errorf("archive: %s is missing (symlinked layers are not supported; save the image again with a current Docker)", name)
	}
	if !st.Mode().IsRegular() {
		return "", fmt.Errorf("archive: %s is not a file", name)
	}
	return p, nil
}

type descriptor struct {
	MediaType string `json:"mediaType"`
	Digest    string `json:"digest"`
	Size      int64  `json:"size"`
}

type ociManifest struct {
	SchemaVersion int          `json:"schemaVersion"`
	MediaType     string       `json:"mediaType"`
	Config        descriptor   `json:"config"`
	Layers        []descriptor `json:"layers"`
}

// Push uploads the image of the archive as repo:tag. When the archive holds
// several images, source picks the one whose RepoTags contain it.
func (c *Client) Push(ctx context.Context, a *Archive, source, repo, tag string) (Pushed, error) {
	return c.push(ctx, a, source, repo, tag, "")
}

// PushKeeping is Push that never moves a tag. Clusters may name an image by
// its tag alone, so a tag that already holds another image keeps it and the
// new image gets the tag "<tag>-<suffix>". The same image is not stored twice.
func (c *Client) PushKeeping(ctx context.Context, a *Archive, source, repo, tag, suffix string) (Pushed, error) {
	suffix = strings.Trim(notTagRE.ReplaceAllString(suffix, "-"), "-.")
	if suffix == "" {
		return Pushed{}, errors.New("a suffix is needed to keep the tags of the registry")
	}
	return c.push(ctx, a, source, repo, tag, suffix)
}

func (c *Client) push(ctx context.Context, a *Archive, source, repo, tag, suffix string) (Pushed, error) {
	if !repoRE.MatchString(repo) || !tagRE.MatchString(tag) {
		return Pushed{}, fmt.Errorf("invalid target %s:%s", repo, tag)
	}
	m := a.manifest[0]
	if len(a.manifest) > 1 {
		found := false
		for _, x := range a.manifest {
			for _, t := range x.RepoTags {
				if t == source {
					m, found = x, true
				}
			}
		}
		if !found {
			return Pushed{}, fmt.Errorf("the archive holds %d images and none is tagged %s", len(a.manifest), source)
		}
	}
	out := Pushed{Repo: repo, Tag: tag, Layers: len(m.Layers)}
	cfgPath, err := a.file(m.Config)
	if err != nil {
		return out, err
	}
	cfg, err := os.ReadFile(cfgPath)
	if err != nil {
		return out, err
	}
	mf := ociManifest{SchemaVersion: 2, MediaType: MediaManifest, Layers: []descriptor{}}
	mf.Config = descriptor{MediaType: MediaConfig, Digest: digestOf(cfg), Size: int64(len(cfg))}
	out.ConfigDigest = mf.Config.Digest
	if suffix != "" {
		for _, t := range []string{tag, tag + "-" + suffix} {
			digest, config, err := c.tagged(ctx, repo, t)
			if err != nil {
				return out, err
			}
			out.Tag = t
			if config == out.ConfigDigest {
				out.Digest = digest
				return out, nil
			}
			if digest == "" {
				break
			}
		}
		// Both tags taken by other images: a bundle built again under the
		// same version. Its own first digits tell it apart.
		if d, _, err := c.tagged(ctx, repo, out.Tag); err != nil {
			return out, err
		} else if d != "" {
			out.Tag = tag + "-" + suffix + "-" + strings.TrimPrefix(out.ConfigDigest, "sha256:")[:12]
		}
		if tag = out.Tag; !tagRE.MatchString(tag) {
			return out, fmt.Errorf("invalid target %s:%s", repo, tag)
		}
	}
	for _, l := range m.Layers {
		lp, err := a.file(l)
		if err != nil {
			return out, err
		}
		blob, media, err := a.layerBlob(lp)
		if err != nil {
			return out, err
		}
		d, err := fileDigest(blob)
		if err != nil {
			return out, err
		}
		up, err := c.putBlob(ctx, repo, d, blob)
		if blob != lp {
			os.Remove(blob)
		}
		if err != nil {
			return out, fmt.Errorf("layer %s: %w", l, err)
		}
		if up {
			out.Uploaded++
		}
		mf.Layers = append(mf.Layers, descriptor{MediaType: media, Digest: d.digest, Size: d.size})
		out.Size += d.size
	}
	up, err := c.putBlobBytes(ctx, repo, cfg)
	if err != nil {
		return out, fmt.Errorf("config: %w", err)
	}
	if up {
		out.Uploaded++
	}
	body, err := json.Marshal(mf)
	if err != nil {
		return out, err
	}
	if err := c.putManifest(ctx, repo, tag, body); err != nil {
		return out, err
	}
	out.Digest = digestOf(body)
	return out, nil
}

// layerBlob returns a file to upload for a layer: compressed layers as they
// are, uncompressed ones gzipped (deterministically) next to them.
func (a *Archive) layerBlob(p string) (string, string, error) {
	f, err := os.Open(p)
	if err != nil {
		return "", "", err
	}
	defer f.Close()
	head := make([]byte, 4)
	n, _ := io.ReadFull(f, head)
	head = head[:n]
	switch {
	case bytes.HasPrefix(head, []byte{0x1f, 0x8b}):
		return p, MediaLayerGzip, nil
	case bytes.Equal(head, []byte{0x28, 0xb5, 0x2f, 0xfd}):
		return p, MediaLayerZstd, nil
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return "", "", err
	}
	out, err := os.CreateTemp(a.dir, "layer-*.gz")
	if err != nil {
		return "", "", err
	}
	zw, err := gzip.NewWriterLevel(out, gzip.DefaultCompression)
	if err == nil {
		_, err = io.Copy(zw, f)
		if cerr := zw.Close(); err == nil {
			err = cerr
		}
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(out.Name())
		return "", "", err
	}
	return out.Name(), MediaLayerGzip, nil
}

type blobDigest struct {
	digest string
	size   int64
}

func digestOf(b []byte) string {
	h := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(h[:])
}

func fileDigest(p string) (blobDigest, error) {
	f, err := os.Open(p)
	if err != nil {
		return blobDigest{}, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return blobDigest{}, err
	}
	return blobDigest{"sha256:" + hex.EncodeToString(h.Sum(nil)), n}, nil
}

func (c *Client) url(p string) string { return strings.TrimRight(c.Base, "/") + p }

func (c *Client) do(req *http.Request) (*http.Response, error) {
	if c.Username != "" {
		req.SetBasicAuth(c.Username, c.Password)
	}
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	return hc.Do(req)
}

// ErrNotFound matches the error of an image or blob the registry lacks.
var ErrNotFound = errors.New("not in the registry")

type httpError struct {
	code int
	text string
}

func (e *httpError) Error() string { return e.text }

func (e *httpError) Is(target error) bool {
	return target == ErrNotFound && e.code == http.StatusNotFound
}

func failure(resp *http.Response, what string) error {
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return &httpError{resp.StatusCode, fmt.Sprintf("%s: HTTP %d %s", what, resp.StatusCode, strings.TrimSpace(string(b)))}
}

// HasBlob reports whether the repository already has the blob.
func (c *Client) HasBlob(ctx context.Context, repo, digest string) (bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, c.url("/v2/"+repo+"/blobs/"+digest), nil)
	if err != nil {
		return false, err
	}
	resp, err := c.do(req)
	if err != nil {
		return false, err
	}
	resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		return true, nil
	case http.StatusNotFound:
		return false, nil
	}
	return false, fmt.Errorf("HEAD blob: HTTP %d", resp.StatusCode)
}

func (c *Client) putBlobBytes(ctx context.Context, repo string, b []byte) (bool, error) {
	d := blobDigest{digestOf(b), int64(len(b))}
	return c.upload(ctx, repo, d, func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(b)), nil })
}

func (c *Client) putBlob(ctx context.Context, repo string, d blobDigest, p string) (bool, error) {
	return c.upload(ctx, repo, d, func() (io.ReadCloser, error) { return os.Open(p) })
}

// upload sends a blob in one PUT unless the registry has it already.
func (c *Client) upload(ctx context.Context, repo string, d blobDigest, open func() (io.ReadCloser, error)) (bool, error) {
	if ok, err := c.HasBlob(ctx, repo, d.digest); err != nil {
		return false, err
	} else if ok {
		return false, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url("/v2/"+repo+"/blobs/uploads/"), nil)
	if err != nil {
		return false, err
	}
	resp, err := c.do(req)
	if err != nil {
		return false, err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		return false, failure(resp, "start upload")
	}
	loc, err := url.Parse(resp.Header.Get("Location"))
	if err != nil || resp.Header.Get("Location") == "" {
		return false, errors.New("start upload: no Location")
	}
	baseURL, _ := url.Parse(c.Base)
	u := baseURL.ResolveReference(loc)
	q := u.Query()
	q.Set("digest", d.digest)
	u.RawQuery = q.Encode()
	body, err := open()
	if err != nil {
		return false, err
	}
	defer body.Close()
	req, err = http.NewRequestWithContext(ctx, http.MethodPut, u.String(), body)
	if err != nil {
		return false, err
	}
	req.ContentLength = d.size
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err = c.do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		return false, failure(resp, "upload")
	}
	return true, nil
}

func (c *Client) putManifest(ctx context.Context, repo, tag string, body []byte) error {
	return c.putManifestAs(ctx, repo, tag, MediaManifest, body)
}

func (c *Client) putManifestAs(ctx context.Context, repo, tag, media string, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.url("/v2/"+repo+"/manifests/"+tag), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", media)
	resp, err := c.do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		return failure(resp, "put manifest")
	}
	if d := resp.Header.Get("Docker-Content-Digest"); d != "" && d != digestOf(body) {
		return fmt.Errorf("put manifest: the registry stored digest %s, expected %s", d, digestOf(body))
	}
	return nil
}

// ManifestDigest returns the digest of repo:tag in the registry ("" when absent).
func (c *Client) ManifestDigest(ctx context.Context, repo, tag string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, c.url("/v2/"+repo+"/manifests/"+tag), nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Accept", MediaManifest+", application/vnd.docker.distribution.manifest.v2+json, application/vnd.oci.image.index.v1+json")
	resp, err := c.do(req)
	if err != nil {
		return "", err
	}
	resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		return resp.Header.Get("Docker-Content-Digest"), nil
	case http.StatusNotFound:
		return "", nil
	}
	return "", fmt.Errorf("HEAD manifest: HTTP %d", resp.StatusCode)
}

// tagged returns the manifest and config digests of repo:tag, both empty when
// the tag does not exist. An image index has no config digest.
func (c *Client) tagged(ctx context.Context, repo, tag string) (digest, config string, err error) {
	if digest, err = c.ManifestDigest(ctx, repo, tag); err != nil || digest == "" {
		return "", "", err
	}
	b, _, _, err := c.manifest(ctx, repo, digest)
	if err != nil {
		return digest, "", nil // an index: another image, as far as this archive goes
	}
	var m ociManifest
	if err := json.Unmarshal(b, &m); err != nil {
		return "", "", fmt.Errorf("manifest of %s:%s: %w", repo, tag, err)
	}
	return digest, m.Config.Digest, nil
}
