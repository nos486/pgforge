package agent

import (
	"bufio"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/klauspost/compress/zstd"
)

// Files of the table and database backups under logicalDir:
//
//	store/<id>/manifest.json      written last: a backup without it is incomplete
//	store/<id>/schema.dump        definitions of the whole database (table level)
//	store/<id>/dump/              pg_dump directory format (database level)
//	pieces/<ab>/<sha256>[.enc]    table data, named by the hash of its rows
//	pieces/<ab>/<name>.damaged    a piece that a restore test could not read
//	work/                         scratch space of the running operation
//
// Pieces are shared: a chunk that did not change since the last backup gives
// the same hash and takes no more disk.
const logicalDir = "/app/pgforge-backups"

const damagedSuffix = ".damaged"

// root is where this instance keeps its backups.
func (l *Logical) root() string {
	if l.B.Instance == "" {
		return logicalDir
	}
	return logicalDir + "-" + l.B.Instance
}

func (l *Logical) work() string { return l.root() + "/work" }

var logicalIDRE = regexp.MustCompile(`^[0-9]{8}-[0-9]{6}-[a-z0-9]{6}$`)

// ---- encryption --------------------------------------------------------------

// Stored files are encrypted when the cluster's repositories are
// (backup.cipher): AES-256-GCM over 64 KiB blocks. The nonce is the block
// number plus a mark on the last block, so a cut or reordered file fails.
const (
	sealMagic = "PGFLOG1\n"
	sealBlock = 64 << 10
)

func sealAEAD(pass string, salt []byte) (cipher.AEAD, error) {
	key, err := hkdf.Key(sha256.New, []byte(pass), salt, "pgforge logical backup v1", 32)
	if err != nil {
		return nil, err
	}
	b, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(b)
}

func sealNonce(n uint64, last bool) []byte {
	b := make([]byte, 12)
	binary.BigEndian.PutUint64(b[:8], n)
	if last {
		b[11] = 1
	}
	return b
}

type sealWriter struct {
	w    io.Writer
	aead cipher.AEAD
	buf  []byte
	n    uint64
}

func newSealWriter(w io.Writer, pass string) (*sealWriter, error) {
	salt := make([]byte, 32)
	if _, err := rand.Read(salt); err != nil {
		return nil, err
	}
	a, err := sealAEAD(pass, salt)
	if err != nil {
		return nil, err
	}
	if _, err := w.Write(append([]byte(sealMagic), salt...)); err != nil {
		return nil, err
	}
	return &sealWriter{w: w, aead: a, buf: make([]byte, 0, sealBlock+16)}, nil
}

func (s *sealWriter) flush(last bool) error {
	out := s.aead.Seal(s.buf[:0], sealNonce(s.n, last), s.buf, nil)
	s.n++
	_, err := s.w.Write(out)
	s.buf = s.buf[:0]
	return err
}

func (s *sealWriter) Write(p []byte) (int, error) {
	total := len(p)
	for len(p) > 0 {
		if len(s.buf) == sealBlock {
			if err := s.flush(false); err != nil {
				return 0, err
			}
		}
		n := min(sealBlock-len(s.buf), len(p))
		s.buf = append(s.buf, p[:n]...)
		p = p[n:]
	}
	return total, nil
}

// Close writes the last block.
func (s *sealWriter) Close() error { return s.flush(true) }

type sealReader struct {
	r    *bufio.Reader
	aead cipher.AEAD
	buf  []byte
	out  []byte
	n    uint64
	done bool
}

func newSealReader(r io.Reader, pass string) (*sealReader, error) {
	head := make([]byte, len(sealMagic)+32)
	if _, err := io.ReadFull(r, head); err != nil || string(head[:len(sealMagic)]) != sealMagic {
		return nil, errors.New("not an encrypted backup file")
	}
	a, err := sealAEAD(pass, head[len(sealMagic):])
	if err != nil {
		return nil, err
	}
	return &sealReader{r: bufio.NewReaderSize(r, 2*sealBlock), aead: a, buf: make([]byte, sealBlock+16)}, nil
}

func (s *sealReader) Read(p []byte) (int, error) {
	for len(s.out) == 0 {
		if s.done {
			return 0, io.EOF
		}
		n, err := io.ReadFull(s.r, s.buf)
		if err != nil && err != io.ErrUnexpectedEOF {
			return 0, fmt.Errorf("the backup file is cut short: %w", io.ErrUnexpectedEOF)
		}
		if _, err := s.r.Peek(1); err != nil {
			s.done = true
		}
		s.out, err = s.aead.Open(s.buf[:0], sealNonce(s.n, s.done), s.buf[:n], nil)
		if err != nil {
			return 0, errors.New("the backup file is damaged or was encrypted with another key")
		}
		s.n++
	}
	n := copy(p, s.out)
	s.out = s.out[n:]
	return n, nil
}

// ---- files -------------------------------------------------------------------

type countWriter struct {
	w io.Writer
	n int64
}

func (c *countWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// writeStored writes a stored file through fill: compressed when compress is
// set, encrypted when pass is set, synced, and renamed into place at the end.
// path is called after fill, because a piece is named by its content.
func writeStored(tmp, pass string, compress bool, fill func(io.Writer) error, path func() string) (size int64, err error) {
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = f.Close()
		_ = os.Remove(tmp) // gone after the rename
	}()
	bw := bufio.NewWriterSize(f, 1<<20)
	count := &countWriter{w: bw}
	var w io.Writer = count
	var closers []io.Closer
	if pass != "" {
		s, err := newSealWriter(w, pass)
		if err != nil {
			return 0, err
		}
		w, closers = s, append(closers, s)
	}
	if compress {
		z, err := zstd.NewWriter(w, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderConcurrency(1))
		if err != nil {
			return 0, err
		}
		w, closers = z, append(closers, z)
	}
	if err := fill(w); err != nil {
		return 0, err
	}
	for i := len(closers) - 1; i >= 0; i-- {
		if err := closers[i].Close(); err != nil {
			return 0, err
		}
	}
	if err := bw.Flush(); err != nil {
		return 0, err
	}
	if err := f.Sync(); err != nil {
		return 0, err
	}
	dst := path()
	if dst == "" {
		return count.n, nil // the content is stored already
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return 0, err
	}
	return count.n, os.Rename(tmp, dst)
}

// openStored reads a file written by writeStored.
func openStored(path, pass string, compressed bool) (io.ReadCloser, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	var r io.Reader = bufio.NewReaderSize(f, 1<<20)
	if pass != "" {
		if r, err = newSealReader(r, pass); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("%s: %w", filepath.Base(path), err)
		}
	}
	if !compressed {
		return struct {
			io.Reader
			io.Closer
		}{r, f}, nil
	}
	z, err := zstd.NewReader(r, zstd.WithDecoderConcurrency(1))
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return struct {
		io.Reader
		io.Closer
	}{z, closeFunc(func() error { z.Close(); return f.Close() })}, nil
}

type closeFunc func() error

func (c closeFunc) Close() error { return c() }

func (l *Logical) dir(id string) string { return l.B.path(filepath.Join(l.root(), "store", id)) }

// pieceName is a piece's file name; encrypted and plain copies are different files.
func pieceName(sha string, encrypted bool) string {
	if encrypted {
		return sha + ".enc"
	}
	return sha
}

func (l *Logical) piecePath(sha string, encrypted bool) string {
	return l.B.path(filepath.Join(l.root(), "pieces", sha[:2], pieceName(sha, encrypted)))
}

func (l *Logical) writeManifest(m *LogicalManifest) error {
	raw, err := json.Marshal(m)
	if err != nil {
		return err
	}
	_, err = writeStored(filepath.Join(l.dir(m.ID), "manifest.tmp"), "", false, func(w io.Writer) error {
		_, err := w.Write(raw)
		return err
	}, func() string { return filepath.Join(l.dir(m.ID), "manifest.json") })
	return err
}

func (l *Logical) readManifest(id string) (*LogicalManifest, error) {
	if !logicalIDRE.MatchString(id) {
		return nil, fmt.Errorf("invalid backup id %q", id)
	}
	raw, err := os.ReadFile(filepath.Join(l.dir(id), "manifest.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("%w: %s", ErrNoLogicalBackup, id)
	}
	if err != nil {
		return nil, err
	}
	var m LogicalManifest
	return &m, json.Unmarshal(raw, &m)
}

// manifests returns the complete backups, newest first.
func (l *Logical) manifests() ([]*LogicalManifest, error) {
	ents, err := os.ReadDir(l.B.path(filepath.Join(l.root(), "store")))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var out []*LogicalManifest
	for _, e := range ents {
		if m, err := l.readManifest(e.Name()); err == nil {
			out = append(out, m)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID > out[j].ID })
	return out, nil
}

// sweep removes incomplete backups and pieces that no backup uses. It runs
// only while the operation slot is held.
func (l *Logical) sweep() error {
	root := l.B.path(l.root())
	ents, err := os.ReadDir(filepath.Join(root, "store"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	used := map[string]bool{}
	for _, e := range ents {
		m, err := l.readManifest(e.Name())
		switch {
		case errors.Is(err, ErrNoLogicalBackup):
			if err := os.RemoveAll(l.dir(e.Name())); err != nil {
				return err
			}
		case err != nil:
			// Never delete pieces when a manifest cannot be read.
			return fmt.Errorf("backup %s: %w", e.Name(), err)
		default:
			for _, t := range m.Tables {
				for _, p := range t.Stored {
					used[pieceName(p.SHA256, m.Encrypted)] = true
				}
			}
		}
	}
	return filepath.WalkDir(filepath.Join(root, "pieces"), func(path string, d os.DirEntry, err error) error {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil || d.IsDir() || used[strings.TrimSuffix(d.Name(), damagedSuffix)] {
			return err
		}
		return os.Remove(path)
	})
}
