package ctlha

import (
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
	"regexp"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/registry"
)

// Registry mirror (plan §13b.5): the standby controller keeps a copy of
// every image tag of the active controller's registry in its own registry,
// so a promoted controller can serve deployments without re-importing the
// bundle. It talks the Docker Registry HTTP API v2 to both registries and
// never deletes anything on the target.

// manifestTypes are accepted when reading manifests.
var manifestTypes = strings.Join([]string{
	"application/vnd.oci.image.index.v1+json",
	"application/vnd.oci.image.manifest.v1+json",
	"application/vnd.docker.distribution.manifest.list.v2+json",
	"application/vnd.docker.distribution.manifest.v2+json",
}, ", ")

// Mirror copies a registry.
type Mirror struct {
	Source string // https://registry.pgforge.local:5000
	Target string // https://127.0.0.1:5000
	HTTP   *http.Client
	// Repositories limits the copy (empty: every repository of the catalog).
	Repositories []string
}

// MirrorResult reports a mirror run.
type MirrorResult struct {
	At          string   `json:"at"`
	Repos       int      `json:"repositories"`
	Tags        int      `json:"tags"`
	TagsCopied  int      `json:"tags_copied"`
	BlobsCopied int      `json:"blobs_copied"`
	Bytes       int64    `json:"bytes_copied"`
	Errors      []string `json:"errors,omitempty"`
	Seconds     float64  `json:"seconds"`
}

var (
	repoRE   = regexp.MustCompile(`^[a-z0-9]+(?:[._-][a-z0-9]+)*(?:/[a-z0-9]+(?:[._-][a-z0-9]+)*)*$`)
	tagRE    = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$`)
	digestRE = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
)

type descriptor struct {
	MediaType string `json:"mediaType"`
	Digest    string `json:"digest"`
	Size      int64  `json:"size"`
}

type manifest struct {
	MediaType string       `json:"mediaType"`
	Config    *descriptor  `json:"config"`
	Layers    []descriptor `json:"layers"`
	Manifests []descriptor `json:"manifests"`
}

// Sync copies every tag that differs on the target.
func (m *Mirror) Sync(ctx context.Context) (*MirrorResult, error) {
	start := time.Now()
	res := &MirrorResult{At: start.UTC().Format(time.RFC3339)}
	defer func() { res.Seconds = time.Since(start).Seconds() }()
	repos := m.Repositories
	if len(repos) == 0 {
		var err error
		repos, err = registry.Catalog(func(path string, v any) error { return m.getJSON(ctx, m.Source, path, v) })
		if err != nil {
			return res, fmt.Errorf("registry catalog: %w", err)
		}
	}
	for _, repo := range repos {
		if !repoRE.MatchString(repo) {
			res.Errors = append(res.Errors, fmt.Sprintf("%s: not a repository name", repo))
			continue
		}
		res.Repos++
		var tl struct {
			Tags []string `json:"tags"`
		}
		if err := m.getJSON(ctx, m.Source, "/v2/"+repo+"/tags/list", &tl); err != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("%s: %v", repo, err))
			continue
		}
		for _, tag := range tl.Tags {
			if !tagRE.MatchString(tag) {
				continue
			}
			res.Tags++
			copied, err := m.copyTag(ctx, repo, tag, res)
			if err != nil {
				res.Errors = append(res.Errors, fmt.Sprintf("%s:%s: %v", repo, tag, err))
				continue
			}
			if copied {
				res.TagsCopied++
			}
		}
		if err := ctx.Err(); err != nil {
			return res, err
		}
	}
	if len(res.Errors) > 0 {
		return res, fmt.Errorf("%d of %d tags failed; first: %s", len(res.Errors), res.Tags, res.Errors[0])
	}
	return res, nil
}

func (m *Mirror) do(ctx context.Context, method, u string, body io.Reader, size int64, hdr map[string]string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, u, body)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.ContentLength = size
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	return m.HTTP.Do(req)
}

func (m *Mirror) getJSON(ctx context.Context, base, path string, out any) error {
	resp, err := m.do(ctx, http.MethodGet, base+path, nil, 0, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: HTTP %d", path, resp.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(out)
}

// fetchManifest reads a manifest by tag or digest and checks its digest.
func (m *Mirror) fetchManifest(ctx context.Context, repo, ref string) ([]byte, string, string, error) {
	resp, err := m.do(ctx, http.MethodGet, m.Source+"/v2/"+repo+"/manifests/"+ref, nil, 0, map[string]string{"Accept": manifestTypes})
	if err != nil {
		return nil, "", "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, "", "", fmt.Errorf("manifest %s: HTTP %d", ref, resp.StatusCode)
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, "", "", err
	}
	sum := sha256.Sum256(b)
	dg := "sha256:" + hex.EncodeToString(sum[:])
	if h := resp.Header.Get("Docker-Content-Digest"); h != "" && h != dg {
		return nil, "", "", fmt.Errorf("manifest %s: digest %s does not match its content (%s)", ref, h, dg)
	}
	if strings.HasPrefix(ref, "sha256:") && ref != dg {
		return nil, "", "", fmt.Errorf("manifest %s: content has digest %s", ref, dg)
	}
	ct := resp.Header.Get("Content-Type")
	if i := strings.IndexByte(ct, ';'); i >= 0 {
		ct = strings.TrimSpace(ct[:i])
	}
	return b, dg, ct, nil
}

// targetDigest is the digest the target holds for a reference ("" if none).
func (m *Mirror) targetDigest(ctx context.Context, repo, ref string) (string, error) {
	resp, err := m.do(ctx, http.MethodHead, m.Target+"/v2/"+repo+"/manifests/"+ref, nil, 0, map[string]string{"Accept": manifestTypes})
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
	return "", fmt.Errorf("target manifest %s: HTTP %d", ref, resp.StatusCode)
}

func (m *Mirror) copyTag(ctx context.Context, repo, tag string, res *MirrorResult) (bool, error) {
	b, dg, ct, err := m.fetchManifest(ctx, repo, tag)
	if err != nil {
		return false, err
	}
	have, err := m.targetDigest(ctx, repo, tag)
	if err != nil {
		return false, err
	}
	if have == dg {
		return false, nil
	}
	if err := m.copyContent(ctx, repo, b, res, 0); err != nil {
		return false, err
	}
	return true, m.putManifest(ctx, repo, tag, b, ct)
}

// copyContent copies what a manifest refers to: child manifests of an
// index, or the config and layer blobs of an image manifest.
func (m *Mirror) copyContent(ctx context.Context, repo string, b []byte, res *MirrorResult, depth int) error {
	if depth > 2 {
		return errors.New("manifest nesting is too deep")
	}
	var mf manifest
	if err := json.Unmarshal(b, &mf); err != nil {
		return fmt.Errorf("manifest: %w", err)
	}
	for _, d := range mf.Manifests {
		if !digestRE.MatchString(d.Digest) {
			return fmt.Errorf("bad digest %q", d.Digest)
		}
		have, err := m.targetDigest(ctx, repo, d.Digest)
		if err != nil {
			return err
		}
		if have == d.Digest {
			continue
		}
		cb, dg, ct, err := m.fetchManifest(ctx, repo, d.Digest)
		if err != nil {
			return err
		}
		if err := m.copyContent(ctx, repo, cb, res, depth+1); err != nil {
			return err
		}
		if err := m.putManifest(ctx, repo, dg, cb, ct); err != nil {
			return err
		}
	}
	blobs := mf.Layers
	if mf.Config != nil {
		blobs = append([]descriptor{*mf.Config}, blobs...)
	}
	for _, d := range blobs {
		if err := m.copyBlob(ctx, repo, d.Digest, res); err != nil {
			return err
		}
	}
	return nil
}

func (m *Mirror) copyBlob(ctx context.Context, repo, dg string, res *MirrorResult) error {
	if !digestRE.MatchString(dg) {
		return fmt.Errorf("bad digest %q", dg)
	}
	resp, err := m.do(ctx, http.MethodHead, m.Target+"/v2/"+repo+"/blobs/"+dg, nil, 0, nil)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		return nil
	}
	src, err := m.do(ctx, http.MethodGet, m.Source+"/v2/"+repo+"/blobs/"+dg, nil, 0, nil)
	if err != nil {
		return err
	}
	defer src.Body.Close()
	if src.StatusCode != http.StatusOK {
		return fmt.Errorf("blob %s: HTTP %d", dg, src.StatusCode)
	}
	up, err := m.do(ctx, http.MethodPost, m.Target+"/v2/"+repo+"/blobs/uploads/", nil, 0, nil)
	if err != nil {
		return err
	}
	up.Body.Close()
	if up.StatusCode != http.StatusAccepted {
		return fmt.Errorf("blob upload %s: HTTP %d", dg, up.StatusCode)
	}
	loc, err := uploadURL(m.Target, up.Header.Get("Location"), dg)
	if err != nil {
		return err
	}
	h := sha256.New()
	body := io.TeeReader(src.Body, h)
	put, err := m.do(ctx, http.MethodPut, loc, body, src.ContentLength, map[string]string{"Content-Type": "application/octet-stream"})
	if err != nil {
		return err
	}
	put.Body.Close()
	if put.StatusCode != http.StatusCreated {
		return fmt.Errorf("blob %s: upload HTTP %d", dg, put.StatusCode)
	}
	if got := "sha256:" + hex.EncodeToString(h.Sum(nil)); got != dg {
		return fmt.Errorf("blob %s: the source sent content with digest %s", dg, got)
	}
	res.BlobsCopied++
	if src.ContentLength > 0 {
		res.Bytes += src.ContentLength
	}
	return nil
}

// uploadURL resolves the Location of an upload session and adds the digest.
func uploadURL(base, loc, dg string) (string, error) {
	if loc == "" {
		return "", errors.New("the registry returned no upload location")
	}
	b, err := url.Parse(base)
	if err != nil {
		return "", err
	}
	l, err := url.Parse(loc)
	if err != nil {
		return "", err
	}
	u := b.ResolveReference(l)
	if u.Host != b.Host {
		return "", fmt.Errorf("the registry sent an upload location on another host (%s)", u.Host)
	}
	q := u.Query()
	q.Set("digest", dg)
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func (m *Mirror) putManifest(ctx context.Context, repo, ref string, b []byte, ct string) error {
	if ct == "" {
		var mf manifest
		_ = json.Unmarshal(b, &mf)
		ct = mf.MediaType
	}
	resp, err := m.do(ctx, http.MethodPut, m.Target+"/v2/"+repo+"/manifests/"+ref, bytes.NewReader(b), int64(len(b)), map[string]string{"Content-Type": ct})
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		return fmt.Errorf("put manifest %s: HTTP %d", ref, resp.StatusCode)
	}
	return nil
}
