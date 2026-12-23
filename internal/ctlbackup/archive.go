package ctlbackup

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/store"
)

// Format is the archive layout version.
const Format = 1

// MaxFileSize skips larger files in the state directory (bundles, images).
const MaxFileSize = 64 << 20

// maxEntry is the largest entry of an archive that is read back: the database
// is archived at any size.
const maxEntry = 8 << 30

// dbFile is the SQLite database inside the state directory.
const dbFile = "pgforge.db"

// skipTop are entries of the state directory that are never archived: the
// live database files (a snapshot is taken instead) and large, re-importable
// content.
var skipTop = map[string]bool{
	dbFile: true, dbFile + "-wal": true, dbFile + "-shm": true, dbFile + "-journal": true,
	"bundles": true, "backups": true, "controller-backups": true, "tmp": true,
	store.CopiesDir: true, restoreDir: true,
	"replica": true, // archives of another controller (ctlha)
}

// skipPrefix are state directories that a restore or a promotion set aside.
var skipPrefix = []string{asidePrefix, "pre-standby-", "pre-promote-"}

// Options says what to archive.
type Options struct {
	// Store is the open controller store; the database is snapshotted from it.
	Store *store.Store
	// DataDir is the controller state directory (master.key, signing.key, ca/, ...).
	DataDir string
	// ConfigDir is the controller config directory (compat.yaml, catalogs); optional.
	ConfigDir string
	// RegistryDir is the registry data directory; only tag -> digest links are kept.
	RegistryDir string
	Version     string
	Now         func() time.Time
}

// FileEntry is one archived file.
type FileEntry struct {
	Path   string      `json:"path"`
	Size   int64       `json:"size"`
	Mode   fs.FileMode `json:"mode"`
	SHA256 string      `json:"sha256"`
}

// ClusterInfo is a cluster and its desired-state version at backup time.
type ClusterInfo struct {
	Name    string `json:"name"`
	Version int    `json:"version"`
}

// RegistryTag is one image tag and the manifest digest it pointed to.
type RegistryTag struct {
	Repository string `json:"repository"`
	Tag        string `json:"tag"`
	Digest     string `json:"digest"`
}

// Manifest describes an archive.
type Manifest struct {
	Format    int           `json:"format"`
	CreatedAt string        `json:"created_at"`
	Version   string        `json:"pgforge_version"`
	Host      string        `json:"host"`
	Clusters  []ClusterInfo `json:"clusters"`
	AuditID   int64         `json:"audit_head_id"`
	AuditHash string        `json:"audit_head_hash"`
	Files     []FileEntry   `json:"files"`
	Skipped   []string      `json:"skipped,omitempty"`
	Registry  []RegistryTag `json:"registry_tags,omitempty"`
}

type entry struct {
	FileEntry
	data []byte
}

// Create builds the clear-text archive (tar.gz) and its manifest. Seal it before writing it anywhere.
func Create(ctx context.Context, o Options) ([]byte, *Manifest, error) {
	if o.Store == nil || o.DataDir == "" {
		return nil, nil, errors.New("ctlbackup: a store and its data directory are required")
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	m := &Manifest{Format: Format, CreatedAt: o.Now().UTC().Format(time.RFC3339), Version: o.Version}
	m.Host, _ = os.Hostname()

	db, auditID, auditHash, err := o.Store.SnapshotBytes(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("ctlbackup: snapshot: %w", err)
	}
	m.AuditID, m.AuditHash = auditID, auditHash
	var entries []entry
	add := func(p string, mode fs.FileMode, b []byte) {
		s := sha256.Sum256(b)
		entries = append(entries, entry{FileEntry{Path: p, Size: int64(len(b)), Mode: mode.Perm(), SHA256: hex.EncodeToString(s[:])}, b})
	}
	add("data/"+dbFile, 0o600, db)

	if err := collect(o.DataDir, "data", true, add, &m.Skipped); err != nil {
		return nil, nil, err
	}
	if o.ConfigDir != "" {
		if _, err := os.Stat(o.ConfigDir); err == nil {
			if err := collect(o.ConfigDir, "config", false, add, &m.Skipped); err != nil {
				return nil, nil, err
			}
		}
	}
	if o.RegistryDir != "" {
		tags, err := RegistryTags(o.RegistryDir)
		if err != nil {
			return nil, nil, err
		}
		m.Registry = tags
	}

	clusters, err := o.Store.ListClusters(ctx)
	if err != nil {
		return nil, nil, err
	}
	for _, c := range clusters {
		m.Clusters = append(m.Clusters, ClusterInfo{Name: c.Name, Version: c.Version})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Path < entries[j].Path })
	for _, e := range entries {
		m.Files = append(m.Files, e.FileEntry)
	}
	mb, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return nil, nil, err
	}

	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	mtime := o.Now().UTC()
	write := func(name string, mode fs.FileMode, b []byte) error {
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: int64(mode), Size: int64(len(b)), ModTime: mtime, Typeflag: tar.TypeReg}); err != nil {
			return err
		}
		_, err := tw.Write(b)
		return err
	}
	if err := write("manifest.json", 0o600, mb); err != nil {
		return nil, nil, err
	}
	for _, e := range entries {
		if err := write(e.Path, e.Mode, e.data); err != nil {
			return nil, nil, err
		}
	}
	if err := tw.Close(); err != nil {
		return nil, nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, nil, err
	}
	return buf.Bytes(), m, nil
}

// collect adds every regular file under dir as prefix/<rel>.
func collect(dir, prefix string, top bool, add func(string, fs.FileMode, []byte), skipped *[]string) error {
	return filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(dir, p)
		if rel == "." {
			return nil
		}
		rel = filepath.ToSlash(rel)
		if top && !strings.Contains(rel, "/") && (skipTop[rel] || slices.ContainsFunc(skipPrefix, func(x string) bool { return strings.HasPrefix(rel, x) })) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			*skipped = append(*skipped, prefix+"/"+rel+" (not a regular file)")
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if info.Size() > MaxFileSize {
			*skipped = append(*skipped, fmt.Sprintf("%s/%s (%d bytes)", prefix, rel, info.Size()))
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		add(prefix+"/"+rel, info.Mode(), b)
		return nil
	})
}

// RegistryTags reads the tag -> manifest digest links of a distribution
// registry (docker/registry/v2/repositories/<repo>/_manifests/tags/<tag>/current/link).
// Blobs are not archived: they come back from the signed bundle, and added
// extensions from the nodes that keep them (controller/extimages.go).
func RegistryTags(dir string) ([]RegistryTag, error) {
	root := filepath.Join(dir, "docker", "registry", "v2", "repositories")
	if _, err := os.Stat(root); errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	var out []RegistryTag
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			// Revisions and layer links are large and not needed.
			if n := d.Name(); n == "_layers" || n == "_uploads" || n == "revisions" || n == "index" {
				return filepath.SkipDir
			}
			return nil
		}
		rel, _ := filepath.Rel(root, p)
		rel = filepath.ToSlash(rel)
		i := strings.Index(rel, "/_manifests/tags/")
		if i < 0 || !strings.HasSuffix(rel, "/current/link") {
			return nil
		}
		tag := strings.TrimSuffix(rel[i+len("/_manifests/tags/"):], "/current/link")
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		out = append(out, RegistryTag{Repository: rel[:i], Tag: tag, Digest: strings.TrimSpace(string(b))})
		return nil
	})
	sort.Slice(out, func(i, j int) bool {
		if out[i].Repository != out[j].Repository {
			return out[i].Repository < out[j].Repository
		}
		return out[i].Tag < out[j].Tag
	})
	return out, err
}

// Contents is a decrypted, verified archive.
type Contents struct {
	Manifest Manifest
	files    map[string][]byte
}

// File returns one archived file.
func (c *Contents) File(p string) ([]byte, bool) {
	b, ok := c.files[p]
	return b, ok
}

// Read decrypts and verifies an archive: every file listed in the manifest
// must be present with its checksum, and nothing else may be present.
func Read(sealed []byte, k Key) (*Contents, error) {
	plain, err := Open(sealed, k)
	if err != nil {
		return nil, err
	}
	gz, err := gzip.NewReader(bytes.NewReader(plain))
	if err != nil {
		return nil, fmt.Errorf("ctlbackup: %w", err)
	}
	tr := tar.NewReader(gz)
	c := &Contents{files: map[string][]byte{}}
	var mb []byte
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("ctlbackup: %w", err)
		}
		if h.Typeflag != tar.TypeReg {
			return nil, fmt.Errorf("ctlbackup: unexpected entry %q", h.Name)
		}
		if !safeName(h.Name) {
			return nil, fmt.Errorf("ctlbackup: unsafe path %q", h.Name)
		}
		if h.Size > maxEntry {
			return nil, fmt.Errorf("ctlbackup: %s is too large (%d bytes)", h.Name, h.Size)
		}
		b, err := io.ReadAll(tr)
		if err != nil {
			return nil, err
		}
		if h.Name == "manifest.json" {
			mb = b
			continue
		}
		c.files[h.Name] = b
	}
	if mb == nil {
		return nil, errors.New("ctlbackup: the archive has no manifest")
	}
	if err := json.Unmarshal(mb, &c.Manifest); err != nil {
		return nil, fmt.Errorf("ctlbackup: manifest: %w", err)
	}
	if c.Manifest.Format != Format {
		return nil, fmt.Errorf("ctlbackup: archive format %d is not supported (want %d)", c.Manifest.Format, Format)
	}
	listed := map[string]bool{}
	for _, f := range c.Manifest.Files {
		b, ok := c.files[f.Path]
		if !ok {
			return nil, fmt.Errorf("ctlbackup: %s is missing", f.Path)
		}
		s := sha256.Sum256(b)
		if hex.EncodeToString(s[:]) != f.SHA256 {
			return nil, fmt.Errorf("ctlbackup: %s checksum mismatch", f.Path)
		}
		listed[f.Path] = true
	}
	for p := range c.files {
		if !listed[p] {
			return nil, fmt.Errorf("ctlbackup: %s is not in the manifest", p)
		}
	}
	if _, ok := c.files["data/"+dbFile]; !ok {
		return nil, errors.New("ctlbackup: the archive has no database")
	}
	return c, nil
}

func safeName(n string) bool {
	if n == "manifest.json" {
		return true
	}
	if !strings.HasPrefix(n, "data/") && !strings.HasPrefix(n, "config/") {
		return false
	}
	return path.Clean(n) == n && !strings.Contains(n, "..") && !strings.HasPrefix(n, "/")
}

// RestoreOptions says where an archive goes.
type RestoreOptions struct {
	DataDir string
	// ConfigDir receives config/ files; empty skips them.
	ConfigDir string
	// Force moves an existing state directory aside (DataDir.pre-restore-<time>).
	Force bool
	Actor string
	Now   func() time.Time
}

// RestoreResult reports a restore.
type RestoreResult struct {
	Manifest Manifest `json:"manifest"`
	MovedTo  string   `json:"moved_to,omitempty"`
	Files    int      `json:"files"`
	Config   int      `json:"config_files"`
	// Warnings are faults of the audit log in the archive. They do not stop
	// the restore: without it the clusters stay without a controller.
	Warnings []string `json:"warnings,omitempty"`
}

// Restore writes a verified archive into an empty (or, with Force, moved
// aside) state directory, then opens the store and checks the database
// integrity before recording the restore in it, with what is wrong with the
// audit chain, if anything.
func Restore(ctx context.Context, sealed []byte, k Key, o RestoreOptions) (*RestoreResult, error) {
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Actor == "" {
		o.Actor = "cli"
	}
	c, err := Read(sealed, k)
	if err != nil {
		return nil, err
	}
	res := &RestoreResult{Manifest: c.Manifest}
	if _, err := os.Stat(filepath.Join(o.DataDir, dbFile)); err == nil {
		if !o.Force {
			return nil, fmt.Errorf("ctlbackup: %s already holds a controller state; stop the controller and use -force to move it aside", o.DataDir)
		}
		res.MovedTo = o.DataDir + ".pre-restore-" + o.Now().UTC().Format("20060102T150405Z")
		if err := os.Rename(o.DataDir, res.MovedTo); err != nil {
			return nil, err
		}
	}
	if err := os.MkdirAll(o.DataDir, 0o700); err != nil {
		return nil, err
	}
	for _, f := range c.Manifest.Files {
		b := c.files[f.Path]
		var target string
		switch {
		case strings.HasPrefix(f.Path, "data/"):
			target = filepath.Join(o.DataDir, filepath.FromSlash(strings.TrimPrefix(f.Path, "data/")))
			res.Files++
		case strings.HasPrefix(f.Path, "config/") && o.ConfigDir != "":
			target = filepath.Join(o.ConfigDir, filepath.FromSlash(strings.TrimPrefix(f.Path, "config/")))
			res.Config++
		default:
			continue
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
			return nil, err
		}
		mode := f.Mode.Perm()
		if mode == 0 {
			mode = 0o600
		}
		if err := writeFile(target, b, mode); err != nil {
			return nil, err
		}
	}

	st, err := store.Open(o.DataDir)
	if errors.Is(err, store.ErrSealed) {
		// Only the passphrase of the old controller opens the keys; the
		// restored controller asks for it at its start. The files are those
		// of the manifest, so check that the database is whole.
		return res, store.CheckDatabase(ctx, o.DataDir)
	}
	if err != nil {
		return nil, fmt.Errorf("ctlbackup: restored state does not open: %w", err)
	}
	defer st.Close()
	if err := st.IntegrityCheck(ctx); err != nil {
		return nil, err
	}
	v, err := st.VerifyAuditChain(ctx)
	if err != nil {
		return nil, err
	}
	if !v.OK {
		res.Warnings = append(res.Warnings, v.Error+": an entry was changed or removed after it was written")
	}
	// Archives of older versions name the newest entry of a moment later.
	if v.HeadID > c.Manifest.AuditID || v.HeadID == c.Manifest.AuditID && v.HeadHash != c.Manifest.AuditHash {
		res.Warnings = append(res.Warnings, fmt.Sprintf("the newest audit entry is %d, and the archive names %d", v.HeadID, c.Manifest.AuditID))
	}
	detail := fmt.Sprintf("archive created %s on %s (pgforge %s), %d clusters", c.Manifest.CreatedAt, c.Manifest.Host, c.Manifest.Version, len(c.Manifest.Clusters))
	if len(res.Warnings) > 0 {
		detail += "; warning: " + strings.Join(res.Warnings, "; ")
	}
	if err := st.Audit(ctx, o.Actor, "controller.restore", "controller", detail); err != nil {
		return nil, err
	}
	return res, nil
}

func writeFile(p string, b []byte, mode fs.FileMode) error {
	tmp := p + ".restore-tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err = errors.Join(err, f.Chmod(mode), f.Sync(), f.Close()); err == nil {
		err = os.Rename(tmp, p)
	}
	if err != nil {
		_ = os.Remove(tmp) // half a file on a full disk helps nobody
	}
	return err
}
