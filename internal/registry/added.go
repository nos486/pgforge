package registry

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/extpkg"
)

// Added describes an image with added packages well enough to put it back,
// under the same digest, into a registry that has the image underneath. The
// layers of the packages are kept apart, by their digests.
type Added struct {
	Ref      string `json:"ref"` // repo:tag@digest
	Media    string `json:"media_type"`
	Manifest []byte `json:"manifest"`
	Config   []byte `json:"config"`
}

// ErrNoBase is returned by PutAdded when the image underneath is missing.
var ErrNoBase = errors.New("the image underneath is not in the registry")

// Added reads the description of an image and its packages; nil when nothing
// was added to the image.
func (c *Client) Added(ctx context.Context, ref string) (*Added, []extpkg.Package, error) {
	im, err := c.Open(ctx, ref)
	if err != nil || len(im.Packages) == 0 {
		return nil, nil, err
	}
	a := &Added{Ref: im.Ref()}
	if a.Manifest, _, a.Media, err = c.manifest(ctx, im.Repo, im.Digest); err != nil {
		return nil, nil, err
	}
	rc, err := c.Layer(ctx, im.Repo, im.ConfigDigest())
	if err != nil {
		return nil, nil, err
	}
	defer rc.Close()
	if a.Config, err = io.ReadAll(io.LimitReader(rc, 16<<20)); err != nil {
		return nil, nil, err
	}
	if _, err := a.open(); err != nil {
		return nil, nil, err
	}
	return a, im.Packages, nil
}

// open checks the description against its digests. A copy that comes from
// elsewhere is thereby the image that the reference names, or an error.
func (a *Added) open() (*PGImage, error) {
	repo, tag, err := SplitRef(a.Ref)
	if err != nil {
		return nil, err
	}
	_, digest, _ := strings.Cut(a.Ref, "@")
	if digest == "" || digestOf(a.Manifest) != digest {
		return nil, fmt.Errorf("%s: the manifest does not match the digest", a.Ref)
	}
	return parseImage(a.Ref, repo, tag, digest, a.Manifest, func(d string) ([]byte, error) {
		if digestOf(a.Config) != d {
			return nil, fmt.Errorf("%s: the configuration does not match the digest", a.Ref)
		}
		return a.Config, nil
	})
}

// Layer reads a blob; Close reports content that does not match the digest,
// once it was read to its end.
func (c *Client) Layer(ctx context.Context, repo, digest string) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url("/v2/"+repo+"/blobs/"+digest), nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		return nil, failure(resp, "GET blob "+digest)
	}
	h := sha256.New()
	return &verified{Reader: io.TeeReader(resp.Body, h), body: resp.Body, h: h, digest: digest}, nil
}

// PutAdded puts an image with added packages back: the packages into the
// library and the image, under its old tag and digest, on top of the image
// underneath. layer supplies the packages the library lacks.
func (c *Client) PutAdded(ctx context.Context, a *Added, layer func(digest string) (io.ReadCloser, error)) ([]extpkg.Package, error) {
	im, err := a.open()
	if err != nil {
		return nil, err
	}
	if len(im.Packages) == 0 {
		return nil, fmt.Errorf("%s has no added packages", a.Ref)
	}
	for _, l := range im.baseLayers() {
		ok, err := c.HasBlob(ctx, im.Repo, l.Digest)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("%w: %s", ErrNoBase, im.BaseRef())
		}
	}
	now := time.Now().UTC().Format(time.RFC3339)
	for _, p := range im.Packages {
		if err := c.putBack(ctx, p, now, layer); err != nil {
			return nil, fmt.Errorf("package %s: %w", p.ID(), err)
		}
		if err := c.mount(ctx, im.Repo, packageRepo(p), p.Digest); err != nil {
			return nil, fmt.Errorf("package %s: %w", p.ID(), err)
		}
	}
	if _, err := c.putBlobBytes(ctx, im.Repo, a.Config); err != nil {
		return nil, err
	}
	media := a.Media
	if media == "" {
		media = MediaManifest
	}
	return im.Packages, c.putManifestAs(ctx, im.Repo, im.Tag, media, a.Manifest)
}

// putBack adds a package to the library unless it is there.
func (c *Client) putBack(ctx context.Context, p extpkg.Package, now string, layer func(string) (io.ReadCloser, error)) error {
	_, err := c.packageOf(ctx, packageRepo(p), packageTag(p))
	if err == nil {
		return nil
	}
	if !errors.Is(err, ErrNotFound) {
		return err
	}
	f, err := os.CreateTemp("", "pgforge-layer-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	rc, err := layer(p.Digest)
	if err != nil {
		return err
	}
	_, err = io.Copy(f, io.LimitReader(rc, p.Size+1))
	rc.Close()
	if err != nil {
		return err
	}
	if d, err := fileDigest(f.Name()); err != nil {
		return err
	} else if d.digest != p.Digest || d.size != p.Size {
		return errors.New("the kept layer has the wrong content")
	}
	return c.PutPackage(ctx, &extpkg.Built{Package: p, LayerPath: f.Name()}, now)
}
