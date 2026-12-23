package agent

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
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
)

// DefaultVaultDir is where the agent keeps what the controller leaves with it
// for its own recovery (plan §11.15).
const DefaultVaultDir = "/app/pgforge-agent/data/controller"

// MaxControllerBackup bounds one controller archive.
const MaxControllerBackup = 512 << 20

// ControllerVault keeps copies of the controller's encrypted backups and the
// last desired state of the node's cluster, so a new controller can be
// restored or can adopt the cluster when the old one is lost. Archives are
// encrypted to the operators' recovery key; the agent cannot read them.
type ControllerVault struct {
	Dir  string
	Keep int // archives kept (default 7)
}

// ControllerState is the desired state the controller last pushed.
type ControllerState struct {
	Cluster   string `json:"cluster"`
	Version   int    `json:"version"`
	UpdatedAt string `json:"updated_at"`
	Spec      string `json:"spec"`
	PushedAt  string `json:"pushed_at,omitempty"`
}

// VaultFile is a stored controller archive.
type VaultFile struct {
	Name    string `json:"name"`
	Size    int64  `json:"size"`
	ModTime string `json:"mod_time"`
}

var (
	ctlBackupName = regexp.MustCompile(`^pgforge-controller-[0-9]{8}T[0-9]{6}Z\.pgfbak$`)
	clusterName   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$`) // what a spec accepts
)

func (v *ControllerVault) dir(sub string) string {
	d := v.Dir
	if d == "" {
		d = DefaultVaultDir
	}
	return filepath.Join(d, sub)
}

// PutBackup stores an archive and keeps the newest Keep.
func (v *ControllerVault) PutBackup(name string, r io.Reader) (VaultFile, error) {
	if !ctlBackupName.MatchString(name) {
		return VaultFile{}, fmt.Errorf("invalid controller backup name %q", name)
	}
	b, err := io.ReadAll(io.LimitReader(r, MaxControllerBackup+1))
	if err != nil {
		return VaultFile{}, err
	}
	if len(b) > MaxControllerBackup {
		return VaultFile{}, errors.New("controller backup is too large")
	}
	if !bytes.HasPrefix(b, []byte("PGFBAK1\n")) {
		return VaultFile{}, errors.New("not a PGForge controller backup")
	}
	d := v.dir("backups")
	if err := os.MkdirAll(d, 0o700); err != nil {
		return VaultFile{}, err
	}
	if err := writeAtomic(filepath.Join(d, name), b, 0o600); err != nil {
		return VaultFile{}, err
	}
	keep := v.Keep
	if keep <= 0 {
		keep = 7
	}
	files, err := v.Backups()
	if err != nil {
		return VaultFile{}, err
	}
	for i := keep; i < len(files); i++ {
		_ = os.Remove(filepath.Join(d, files[i].Name))
	}
	return VaultFile{Name: name, Size: int64(len(b)), ModTime: time.Now().UTC().Format(time.RFC3339)}, nil
}

// Backups lists the stored archives, newest first.
func (v *ControllerVault) Backups() ([]VaultFile, error) {
	ents, err := os.ReadDir(v.dir("backups"))
	if errors.Is(err, os.ErrNotExist) {
		return []VaultFile{}, nil
	}
	if err != nil {
		return nil, err
	}
	out := []VaultFile{}
	for _, e := range ents {
		if !ctlBackupName.MatchString(e.Name()) {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		out = append(out, VaultFile{Name: e.Name(), Size: info.Size(), ModTime: info.ModTime().UTC().Format(time.RFC3339)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name > out[j].Name })
	return out, nil
}

// PutState records the cluster's desired state.
func (v *ControllerVault) PutState(st ControllerState) error {
	if !clusterName.MatchString(st.Cluster) {
		return fmt.Errorf("invalid cluster name %q", st.Cluster)
	}
	if st.Version <= 0 || strings.TrimSpace(st.Spec) == "" {
		return errors.New("a version and a spec are required")
	}
	st.PushedAt = time.Now().UTC().Format(time.RFC3339)
	b, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	d := v.dir("state")
	if err := os.MkdirAll(d, 0o700); err != nil {
		return err
	}
	return writeAtomic(filepath.Join(d, st.Cluster+".json"), b, 0o600)
}

// States returns every recorded desired state.
func (v *ControllerVault) States() ([]ControllerState, error) {
	ents, err := os.ReadDir(v.dir("state"))
	if errors.Is(err, os.ErrNotExist) {
		return []ControllerState{}, nil
	}
	if err != nil {
		return nil, err
	}
	out := []ControllerState{}
	for _, e := range ents {
		if !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(v.dir("state"), e.Name()))
		if err != nil {
			return nil, err
		}
		var st ControllerState
		if err := json.Unmarshal(b, &st); err != nil {
			return nil, fmt.Errorf("%s: %w", e.Name(), err)
		}
		out = append(out, st)
	}
	return out, nil
}

// ControllerImage describes the PostgreSQL image of a cluster with the
// extensions that were added to it. The image exists only in the controller's
// registry and no bundle brings it back, so a node keeps its description and
// the layers of the packages (Blobs), for a new registry.
type ControllerImage struct {
	Cluster  string          `json:"cluster"`
	Image    json.RawMessage `json:"image"`
	Blobs    []string        `json:"blobs"` // sha256:<hex>
	PushedAt string          `json:"pushed_at,omitempty"`
}

var blobDigest = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// blobGrace protects blobs whose image description is still on its way.
const blobGrace = 6 * time.Hour

func (v *ControllerVault) blob(digest string) (string, error) {
	if !blobDigest.MatchString(digest) {
		return "", fmt.Errorf("invalid digest %q", digest)
	}
	return filepath.Join(v.dir("images"), "blobs", strings.Replace(digest, ":", "-", 1)), nil
}

// PutBlob stores a blob under its digest and refuses other content.
func (v *ControllerVault) PutBlob(digest string, r io.Reader) error {
	target, err := v.blob(digest)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(target), ".pgforge-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, h), io.LimitReader(r, MaxControllerBackup+1))
	if err != nil {
		return err
	}
	if n > MaxControllerBackup {
		return errors.New("the layer is too large")
	}
	if got := "sha256:" + hex.EncodeToString(h.Sum(nil)); got != digest {
		return fmt.Errorf("the content has digest %s, not %s", got, digest)
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), target)
}

// PutImage records the image of a cluster, whose blobs must be here, and
// drops the blobs no cluster needs any more.
func (v *ControllerVault) PutImage(im ControllerImage) error {
	if !clusterName.MatchString(im.Cluster) {
		return fmt.Errorf("invalid cluster name %q", im.Cluster)
	}
	for _, d := range im.Blobs {
		p, err := v.blob(d)
		if err != nil {
			return err
		}
		if _, err := os.Stat(p); err != nil {
			return fmt.Errorf("the layer %s is not here", d)
		}
	}
	im.PushedAt = time.Now().UTC().Format(time.RFC3339)
	b, err := json.MarshalIndent(im, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(v.dir("images"), 0o700); err != nil {
		return err
	}
	if err := writeAtomic(filepath.Join(v.dir("images"), im.Cluster+".json"), b, 0o600); err != nil {
		return err
	}
	all, err := v.Images()
	if err != nil {
		return err // an unreadable description: keep every blob
	}
	used := map[string]bool{}
	for _, x := range all {
		for _, d := range x.Blobs {
			used[strings.Replace(d, ":", "-", 1)] = true
		}
	}
	dir := filepath.Join(v.dir("images"), "blobs")
	ents, _ := os.ReadDir(dir)
	for _, e := range ents {
		if info, err := e.Info(); err == nil && !used[e.Name()] && time.Since(info.ModTime()) > blobGrace {
			_ = os.Remove(filepath.Join(dir, e.Name()))
		}
	}
	return nil
}

// Images lists the recorded images.
func (v *ControllerVault) Images() ([]ControllerImage, error) {
	files, err := filepath.Glob(filepath.Join(v.dir("images"), "*.json"))
	if err != nil {
		return nil, err
	}
	out := []ControllerImage{}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			return nil, err
		}
		var im ControllerImage
		if err := json.Unmarshal(b, &im); err != nil {
			return nil, fmt.Errorf("%s: %w", filepath.Base(f), err)
		}
		out = append(out, im)
	}
	return out, nil
}

func (s *Server) vault() *ControllerVault {
	if s.Vault != nil {
		return s.Vault
	}
	return &ControllerVault{}
}

func (s *Server) vaultRoutes(mux *http.ServeMux) {
	mux.HandleFunc("PUT /v1/controller/backups/{name}", func(w http.ResponseWriter, r *http.Request) {
		if s.Guard != nil && s.Guard.Engaged() {
			writeErr(w, http.StatusServiceUnavailable, errors.New("the disk guard is engaged; controller backup copy refused"))
			return
		}
		f, err := s.vault().PutBackup(r.PathValue("name"), r.Body)
		s.reply(w, r, "controller backup stored", f, err)
	})
	mux.HandleFunc("PUT /v1/controller/images/blobs/{digest}", func(w http.ResponseWriter, r *http.Request) {
		if s.Guard != nil && s.Guard.Engaged() {
			writeErr(w, http.StatusServiceUnavailable, errors.New("the disk guard is engaged; copy of an extension's layer refused"))
			return
		}
		d := r.PathValue("digest")
		s.reply(w, r, "", map[string]string{"digest": d}, s.vault().PutBlob(d, r.Body))
	})
	// GET also answers HEAD: is the blob here?
	mux.HandleFunc("GET /v1/controller/images/blobs/{digest}", func(w http.ResponseWriter, r *http.Request) {
		p, err := s.vault().blob(r.PathValue("digest"))
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		f, err := os.Open(p)
		if err != nil {
			writeErr(w, http.StatusNotFound, errors.New("the layer is not here"))
			return
		}
		defer f.Close()
		w.Header().Set("Content-Type", "application/octet-stream")
		http.ServeContent(w, r, "", time.Time{}, f)
	})
	mux.HandleFunc("PUT /v1/controller/images", func(w http.ResponseWriter, r *http.Request) {
		var im ControllerImage
		if err := decode(r, &im); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		s.reply(w, r, "image with added extensions recorded", map[string]string{"cluster": im.Cluster}, s.vault().PutImage(im))
	})
	mux.HandleFunc("GET /v1/controller/images", func(w http.ResponseWriter, r *http.Request) {
		l, err := s.vault().Images()
		s.reply(w, r, "", l, err)
	})
	mux.HandleFunc("GET /v1/controller/backups", func(w http.ResponseWriter, r *http.Request) {
		f, err := s.vault().Backups()
		s.reply(w, r, "", f, err)
	})
	mux.HandleFunc("PUT /v1/controller/state", func(w http.ResponseWriter, r *http.Request) {
		var st ControllerState
		if err := decode(r, &st); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		s.reply(w, r, "", map[string]any{"cluster": st.Cluster, "version": st.Version}, s.vault().PutState(st))
	})
	mux.HandleFunc("GET /v1/controller/state", func(w http.ResponseWriter, r *http.Request) {
		st, err := s.vault().States()
		s.reply(w, r, "", st, err)
	})
}

// PutControllerBackup copies an encrypted controller archive to the node.
func (c *Client) PutControllerBackup(ctx context.Context, name string, data []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.BaseURL+"/v1/controller/backups/"+url.PathEscape(name), bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := c.send(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var e map[string]string
		_ = json.NewDecoder(resp.Body).Decode(&e)
		return fmt.Errorf("agent PUT controller backup: %s: %s", resp.Status, e["error"])
	}
	return nil
}

// ControllerBackups lists the archives the node holds.
func (c *Client) ControllerBackups(ctx context.Context) ([]VaultFile, error) {
	var out []VaultFile
	return out, c.do(ctx, http.MethodGet, "/v1/controller/backups", nil, &out)
}

// PutControllerState records the cluster's desired state on the node.
func (c *Client) PutControllerState(ctx context.Context, st ControllerState) error {
	var out map[string]any
	return c.do(ctx, http.MethodPut, "/v1/controller/state", st, &out)
}

// ControllerStates reads the desired states the node holds.
func (c *Client) ControllerStates(ctx context.Context) ([]ControllerState, error) {
	var out []ControllerState
	return out, c.do(ctx, http.MethodGet, "/v1/controller/state", nil, &out)
}

// PutControllerImage copies the image of a cluster to the node: the layers it
// lacks, opened with layer, then the description.
func (c *Client) PutControllerImage(ctx context.Context, im ControllerImage, layer func(digest string) (io.ReadCloser, error)) error {
	for _, d := range im.Blobs {
		if err := c.putBlob(ctx, d, layer); err != nil {
			return err
		}
	}
	var out map[string]any
	return c.do(ctx, http.MethodPut, "/v1/controller/images", im, &out)
}

func (c *Client) putBlob(ctx context.Context, digest string, layer func(string) (io.ReadCloser, error)) error {
	u := c.BaseURL + "/v1/controller/images/blobs/" + url.PathEscape(digest)
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, u, nil)
	if err != nil {
		return err
	}
	resp, err := c.send(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		return nil
	}
	rc, err := layer(digest)
	if err != nil {
		return err
	}
	defer rc.Close()
	if req, err = http.NewRequestWithContext(ctx, http.MethodPut, u, rc); err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	if resp, err = c.send(req); err != nil {
		return err
	}
	defer resp.Body.Close()
	return blobStatus(resp, "PUT")
}

func blobStatus(resp *http.Response, method string) error {
	if resp.StatusCode == http.StatusOK {
		return nil
	}
	var e map[string]string
	_ = json.NewDecoder(resp.Body).Decode(&e)
	return fmt.Errorf("agent %s extension layer: %s: %s", method, resp.Status, e["error"])
}

// ControllerImages reads the images the node keeps.
func (c *Client) ControllerImages(ctx context.Context) ([]ControllerImage, error) {
	var out []ControllerImage
	return out, c.do(ctx, http.MethodGet, "/v1/controller/images", nil, &out)
}

// ControllerBlob reads a layer the node keeps.
func (c *Client) ControllerBlob(ctx context.Context, digest string) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/v1/controller/images/blobs/"+url.PathEscape(digest), nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.send(req)
	if err != nil {
		return nil, err
	}
	if err := blobStatus(resp, "GET"); err != nil {
		resp.Body.Close()
		return nil, err
	}
	return resp.Body, nil
}
