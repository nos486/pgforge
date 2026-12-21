package agent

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
	clusterName   = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)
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
	resp, err := c.HTTP.Do(req)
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
