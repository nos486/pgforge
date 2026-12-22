// Package bundle builds and verifies the signed offline bundle of plan §13:
// a tar.zst archive whose manifest.json lists the sha256 of every file and
// whose manifest.sig is an ed25519 signature over manifest.json.
package bundle

import (
	"archive/tar"
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"
)

const (
	ManifestName  = "manifest.json"
	SignatureName = "manifest.sig"
	FormatVersion = 1
)

// FileEntry is one file listed in the manifest.
type FileEntry struct {
	Path   string `json:"path"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

// Image is a container image shipped in the bundle.
type Image struct {
	Ref    string `json:"ref"`    // e.g. pgforge/postgres:18.7-ts2.30-b1
	Digest string `json:"digest"` // image ID / manifest digest
	File   string `json:"file"`   // images/<name>.tar.zst
}

// Manifest describes a bundle.
type Manifest struct {
	Format               int               `json:"format"`
	Name                 string            `json:"name"`
	Version              string            `json:"version"`
	Arch                 string            `json:"arch"`
	Created              time.Time         `json:"created"`
	MinControllerVersion string            `json:"min_controller_version,omitempty"`
	Components           map[string]string `json:"components,omitempty"`
	Images               []Image           `json:"images,omitempty"`
	Files                []FileEntry       `json:"files"`
	KeyID                string            `json:"key_id"`
}

// KeyID is a short fingerprint of a public key.
func KeyID(pub ed25519.PublicKey) string {
	h := sha256.Sum256(pub)
	return hex.EncodeToString(h[:8])
}

// GenerateKey creates a signing key pair.
func GenerateKey() (ed25519.PublicKey, ed25519.PrivateKey, error) {
	return ed25519.GenerateKey(rand.Reader)
}

// EncodeKey/DecodeKey store keys as base64 text files.
func EncodeKey(k []byte) []byte { return []byte(base64.StdEncoding.EncodeToString(k) + "\n") }

// DecodePublicKey parses a base64 ed25519 public key.
func DecodePublicKey(b []byte) (ed25519.PublicKey, error) {
	k, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(b)))
	if err != nil || len(k) != ed25519.PublicKeySize {
		return nil, errors.New("bundle: invalid public key")
	}
	return ed25519.PublicKey(k), nil
}

// DecodePrivateKey parses a base64 ed25519 private key.
func DecodePrivateKey(b []byte) (ed25519.PrivateKey, error) {
	k, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(b)))
	if err != nil || len(k) != ed25519.PrivateKeySize {
		return nil, errors.New("bundle: invalid private key")
	}
	return ed25519.PrivateKey(k), nil
}

// Seal hashes every file under dir (except the manifest and signature), writes
// manifest.json and manifest.sig into dir, and returns the manifest.
func Seal(dir string, m Manifest, priv ed25519.PrivateKey) (*Manifest, error) {
	m.Format = FormatVersion
	if m.Created.IsZero() {
		m.Created = time.Now().UTC().Truncate(time.Second)
	}
	m.KeyID = KeyID(priv.Public().(ed25519.PublicKey))
	m.Files = nil
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("bundle: %s is not a regular file", p)
		}
		rel, _ := filepath.Rel(dir, p)
		rel = filepath.ToSlash(rel)
		if rel == ManifestName || rel == SignatureName {
			return nil
		}
		sum, size, err := hashFile(p)
		if err != nil {
			return err
		}
		m.Files = append(m.Files, FileEntry{Path: rel, Size: size, SHA256: sum})
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(m.Files, func(i, j int) bool { return m.Files[i].Path < m.Files[j].Path })
	mb, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(dir, ManifestName), mb, 0o644); err != nil {
		return nil, err
	}
	sig := ed25519.Sign(priv, mb)
	if err := os.WriteFile(filepath.Join(dir, SignatureName), EncodeKey(sig), 0o644); err != nil {
		return nil, err
	}
	return &m, nil
}

func hashFile(p string) (string, int64, error) {
	f, err := os.Open(p)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

// Pack writes dir as a zstd-compressed tar to out. The manifest and signature
// are written first so a reader can verify the signature before the payload.
func Pack(dir, out string) error {
	f, err := os.Create(out)
	if err != nil {
		return err
	}
	defer f.Close()
	zw, err := zstd.NewWriter(f, zstd.WithEncoderLevel(zstd.SpeedDefault))
	if err != nil {
		return err
	}
	tw := tar.NewWriter(zw)
	var files []string
	err = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, _ := filepath.Rel(dir, p)
		files = append(files, filepath.ToSlash(rel))
		return nil
	})
	if err != nil {
		return err
	}
	sort.SliceStable(files, func(i, j int) bool {
		return rank(files[i]) < rank(files[j]) || rank(files[i]) == rank(files[j]) && files[i] < files[j]
	})
	for _, rel := range files {
		if err := addFile(tw, filepath.Join(dir, filepath.FromSlash(rel)), rel); err != nil {
			return err
		}
	}
	if err := tw.Close(); err != nil {
		return err
	}
	if err := zw.Close(); err != nil {
		return err
	}
	return f.Close()
}

func rank(p string) int {
	switch p {
	case ManifestName:
		return 0
	case SignatureName:
		return 1
	}
	return 2
}

func addFile(tw *tar.Writer, src, name string) error {
	f, err := os.Open(src)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	hdr := &tar.Header{Name: name, Mode: int64(st.Mode().Perm()), Size: st.Size(), ModTime: st.ModTime().UTC().Truncate(time.Second), Typeflag: tar.TypeReg, Format: tar.FormatPAX}
	if err := tw.WriteHeader(hdr); err != nil {
		return err
	}
	_, err = io.Copy(tw, f)
	return err
}

// Verify checks an archive against trusted public keys: the signature over
// manifest.json, then the size and sha256 of every file, with no missing or
// extra files. When dest is not empty, verified files are extracted there.
func Verify(archive string, trusted []ed25519.PublicKey, dest string) (*Manifest, error) {
	f, err := os.Open(archive)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return VerifyReader(f, trusted, dest)
}

// VerifyReader is Verify for an archive that is read as a stream, for
// example one that was split into parts.
func VerifyReader(r io.Reader, trusted []ed25519.PublicKey, dest string) (*Manifest, error) {
	zr, err := zstd.NewReader(r)
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	tr := tar.NewReader(zr)

	var manifestBytes, sig []byte
	var m *Manifest
	want := map[string]FileEntry{}
	seen := map[string]bool{}
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("bundle: read: %w", err)
		}
		name, err := cleanName(hdr.Name)
		if err != nil {
			return nil, err
		}
		if hdr.Typeflag != tar.TypeReg {
			return nil, fmt.Errorf("bundle: %s: only regular files are allowed", name)
		}
		switch name {
		case ManifestName:
			if manifestBytes, err = io.ReadAll(io.LimitReader(tr, 16<<20)); err != nil {
				return nil, err
			}
			continue
		case SignatureName:
			b, err := io.ReadAll(io.LimitReader(tr, 4096))
			if err != nil {
				return nil, err
			}
			if sig, err = base64.StdEncoding.DecodeString(strings.TrimSpace(string(b))); err != nil {
				return nil, errors.New("bundle: invalid signature encoding")
			}
			// The manifest is packed first; verify before touching the payload.
			if m, err = checkManifest(manifestBytes, sig, trusted); err != nil {
				return nil, err
			}
			for _, e := range m.Files {
				want[e.Path] = e
			}
			continue
		}
		if m == nil {
			return nil, errors.New("bundle: payload before a verified manifest")
		}
		e, ok := want[name]
		if !ok {
			return nil, fmt.Errorf("bundle: %s is not listed in the manifest", name)
		}
		if seen[name] {
			return nil, fmt.Errorf("bundle: %s appears twice", name)
		}
		seen[name] = true
		h := sha256.New()
		var w io.Writer = h
		var out *os.File
		if dest != "" {
			target := filepath.Join(dest, filepath.FromSlash(name))
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return nil, err
			}
			if out, err = os.OpenFile(target+".partial", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644); err != nil {
				return nil, err
			}
			w = io.MultiWriter(h, out)
		}
		n, err := io.Copy(w, tr)
		if out != nil {
			out.Close()
		}
		if err != nil {
			return nil, err
		}
		if n != e.Size || hex.EncodeToString(h.Sum(nil)) != e.SHA256 {
			if out != nil {
				os.Remove(out.Name())
			}
			return nil, fmt.Errorf("bundle: %s: checksum mismatch", name)
		}
		if out != nil {
			if err := os.Rename(out.Name(), strings.TrimSuffix(out.Name(), ".partial")); err != nil {
				return nil, err
			}
		}
	}
	if m == nil {
		return nil, errors.New("bundle: manifest or signature missing")
	}
	var missing []string
	for p := range want {
		if !seen[p] {
			missing = append(missing, p)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return nil, fmt.Errorf("bundle: missing files: %s", strings.Join(missing, ", "))
	}
	if dest != "" {
		if err := os.WriteFile(filepath.Join(dest, ManifestName), manifestBytes, 0o644); err != nil {
			return nil, err
		}
	}
	return m, nil
}

func checkManifest(mb, sig []byte, trusted []ed25519.PublicKey) (*Manifest, error) {
	if mb == nil {
		return nil, errors.New("bundle: manifest must precede its signature")
	}
	ok := false
	for _, k := range trusted {
		if ed25519.Verify(k, mb, sig) {
			ok = true
			break
		}
	}
	if !ok {
		return nil, errors.New("bundle: signature is not valid for any trusted key")
	}
	var m Manifest
	dec := json.NewDecoder(bytes.NewReader(mb))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("bundle: manifest: %w", err)
	}
	if m.Format != FormatVersion {
		return nil, fmt.Errorf("bundle: unsupported format %d", m.Format)
	}
	for _, e := range m.Files {
		if _, err := cleanName(e.Path); err != nil {
			return nil, err
		}
	}
	return &m, nil
}

func cleanName(n string) (string, error) {
	c := path.Clean(n)
	if c != n || strings.HasPrefix(c, "/") || c == ".." || strings.HasPrefix(c, "../") || c == "." {
		return "", fmt.Errorf("bundle: unsafe path %q", n)
	}
	return c, nil
}
