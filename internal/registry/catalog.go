package registry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
)

// Browsing and maintenance of the internal registry (plan §13b.2, §13b.5).

// UnverifiedPrefix is the namespace of images uploaded without a signed
// bundle. Cluster specs cannot use them until an admin trusts them, which
// copies the image out of this namespace (plan §13b.3).
const UnverifiedPrefix = "unverified/"

// Image is one tag in the registry.
type Image struct {
	Repo     string `json:"repo"`
	Tag      string `json:"tag"`
	Digest   string `json:"digest"`
	Size     int64  `json:"size"` // config and layers, compressed
	Layers   int    `json:"layers"`
	Arch     string `json:"arch,omitempty"`
	OS       string `json:"os,omitempty"`
	Created  string `json:"created,omitempty"`
	Trusted  bool   `json:"trusted"`
	Manifest string `json:"-"`
}

// Ref is repo:tag.
func (i Image) Ref() string { return i.Repo + ":" + i.Tag }

func (c *Client) getJSON(ctx context.Context, path string, v any) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url(path), nil)
	if err != nil {
		return 0, err
	}
	resp, err := c.do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, failure(resp, "GET "+path)
	}
	return resp.StatusCode, json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(v)
}

// Repositories lists the repositories.
func (c *Client) Repositories(ctx context.Context) ([]string, error) {
	return Catalog(func(path string, v any) error {
		_, err := c.getJSON(ctx, path, v)
		return err
	})
}

// catalogPage is the page size of catalog requests: the registry refuses
// more than its catalog.maxentries (1000).
const catalogPage = 500

// Catalog reads every page of a registry's repository list through get,
// which fetches a path as JSON.
func Catalog(get func(path string, v any) error) ([]string, error) {
	var out []string
	last := ""
	for {
		var page struct {
			Repositories []string `json:"repositories"`
		}
		path := fmt.Sprintf("/v2/_catalog?n=%d", catalogPage)
		if last != "" {
			path += "&last=" + url.QueryEscape(last)
		}
		if err := get(path, &page); err != nil {
			return out, err
		}
		out = append(out, page.Repositories...)
		n := len(page.Repositories)
		if n < catalogPage || page.Repositories[n-1] == last {
			return out, nil
		}
		last = page.Repositories[n-1]
	}
}

// Tags lists a repository's tags (none when the repository is empty).
func (c *Client) Tags(ctx context.Context, repo string) ([]string, error) {
	var out struct {
		Tags []string `json:"tags"`
	}
	code, err := c.getJSON(ctx, "/v2/"+repo+"/tags/list", &out)
	if code == http.StatusNotFound {
		return nil, nil
	}
	return out.Tags, err
}

// manifest fetches the manifest of repo:ref with its digest and media type.
func (c *Client) manifest(ctx context.Context, repo, ref string) ([]byte, string, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url("/v2/"+repo+"/manifests/"+ref), nil)
	if err != nil {
		return nil, "", "", err
	}
	req.Header.Set("Accept", MediaManifest+", application/vnd.docker.distribution.manifest.v2+json")
	resp, err := c.do(req)
	if err != nil {
		return nil, "", "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, "", "", failure(resp, "GET manifest "+repo+":"+ref)
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	d := resp.Header.Get("Docker-Content-Digest")
	if d == "" {
		d = digestOf(b)
	}
	return b, d, resp.Header.Get("Content-Type"), err
}

// Inspect describes repo:tag (digest, size, architecture, creation time).
func (c *Client) Inspect(ctx context.Context, repo, tag string) (Image, error) {
	im := Image{Repo: repo, Tag: tag, Trusted: !strings.HasPrefix(repo, UnverifiedPrefix)}
	b, d, _, err := c.manifest(ctx, repo, tag)
	if err != nil {
		return im, err
	}
	im.Digest, im.Manifest = d, string(b)
	var m ociManifest
	if err := json.Unmarshal(b, &m); err != nil {
		return im, fmt.Errorf("manifest of %s:%s: %w", repo, tag, err)
	}
	im.Size, im.Layers = m.Config.Size, len(m.Layers)
	for _, l := range m.Layers {
		im.Size += l.Size
	}
	if m.Config.Digest != "" {
		var cfg struct {
			Architecture string `json:"architecture"`
			OS           string `json:"os"`
			Created      string `json:"created"`
		}
		if _, err := c.getJSON(ctx, "/v2/"+repo+"/blobs/"+m.Config.Digest, &cfg); err == nil {
			im.Arch, im.OS, im.Created = cfg.Architecture, cfg.OS, cfg.Created
		}
	}
	return im, nil
}

// List describes every tag of every repository.
func (c *Client) List(ctx context.Context) ([]Image, error) {
	repos, err := c.Repositories(ctx)
	if err != nil {
		return nil, err
	}
	out := []Image{}
	for _, repo := range repos {
		tags, err := c.Tags(ctx, repo)
		if err != nil {
			return nil, err
		}
		for _, t := range tags {
			im, err := c.Inspect(ctx, repo, t)
			if err != nil {
				im.Repo, im.Tag = repo, t
			}
			out = append(out, im)
		}
	}
	return out, nil
}

// Copy puts repo:tag under toRepo:toTag inside the registry: blobs are
// mounted across repositories (no data moves) and the manifest is stored
// unchanged, so the digest stays the same.
func (c *Client) Copy(ctx context.Context, repo, tag, toRepo, toTag string) (string, error) {
	if !repoRE.MatchString(toRepo) || !tagRE.MatchString(toTag) {
		return "", fmt.Errorf("invalid target %s:%s", toRepo, toTag)
	}
	b, d, _, err := c.manifest(ctx, repo, tag)
	if err != nil {
		return "", err
	}
	var m ociManifest
	if err := json.Unmarshal(b, &m); err != nil {
		return "", err
	}
	for _, l := range append([]descriptor{m.Config}, m.Layers...) {
		if err := c.mount(ctx, toRepo, repo, l.Digest); err != nil {
			return "", err
		}
	}
	if err := c.putManifest(ctx, toRepo, toTag, b); err != nil {
		return "", err
	}
	return d, nil
}

func (c *Client) mount(ctx context.Context, repo, from, digest string) error {
	if ok, err := c.HasBlob(ctx, repo, digest); err == nil && ok {
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url("/v2/"+repo+"/blobs/uploads/?mount="+digest+"&from="+from), bytes.NewReader(nil))
	if err != nil {
		return err
	}
	resp, err := c.do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		return failure(resp, "mount "+digest)
	}
	return nil
}

// Delete removes the manifest repo:tag points to (and with it every tag of
// that digest in the repository). Blobs go at the next garbage collection.
func (c *Client) Delete(ctx context.Context, repo, tag string) (string, error) {
	d, err := c.ManifestDigest(ctx, repo, tag)
	if err != nil {
		return "", err
	}
	if d == "" {
		return "", errors.New(repo + ":" + tag + " is not in the registry")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, c.url("/v2/"+repo+"/manifests/"+d), nil)
	if err != nil {
		return "", err
	}
	resp, err := c.do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		return "", failure(resp, "delete "+repo+":"+tag)
	}
	return d, nil
}

// Platform returns the architecture and OS of the archive's image tagged
// source (the only image when source is "").
func (a *Archive) Platform(source string) (arch, osName string, err error) {
	if len(a.manifest) == 0 {
		return "", "", errors.New("the archive holds no image")
	}
	m := a.manifest[0]
	for _, x := range a.manifest {
		for _, t := range x.RepoTags {
			if t == source {
				m = x
			}
		}
	}
	p, err := a.file(m.Config)
	if err != nil {
		return "", "", err
	}
	b, err := os.ReadFile(p)
	if err != nil {
		return "", "", err
	}
	var cfg struct {
		Architecture string `json:"architecture"`
		OS           string `json:"os"`
	}
	if err := json.Unmarshal(b, &cfg); err != nil {
		return "", "", err
	}
	return cfg.Architecture, cfg.OS, nil
}
