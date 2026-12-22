// Package extpkg turns PostgreSQL extensions that the standard image does
// not ship into image layers: it reads Debian packages (and plain archives
// of extension files), resolves their dependencies against what the image
// already has, and downloads them from signed APT repositories. No Docker,
// apt or dpkg is needed, and no maintainer script ever runs.
package extpkg

import (
	"archive/tar"
	"archive/zip"
	"bufio"
	"bytes"
	"crypto/sha256"
	"debug/elf"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"
	"github.com/therootcompany/xz"
)

// Extension is one extension as its control file describes it.
type Extension struct {
	Name     string   `json:"name"`
	Version  string   `json:"version,omitempty"`
	Comment  string   `json:"comment,omitempty"`
	Requires []string `json:"requires,omitempty"`
	// Library is the shared library of the extension ("" for SQL only).
	Library string `json:"library,omitempty"`
	PGMajor int    `json:"pg_major,omitempty"`
}

// Package is one Debian package, or one upload of extension files, as an
// image layer. The metadata travels in the labels of every image that
// carries the layer, so an image always says what was added to it.
type Package struct {
	Name        string      `json:"name"`
	Version     string      `json:"version"`
	Arch        string      `json:"arch"` // amd64 | arm64 | all
	Codename    string      `json:"codename,omitempty"`
	Description string      `json:"description,omitempty"`
	Depends     string      `json:"depends,omitempty"`
	Provides    string      `json:"provides,omitempty"`
	Source      string      `json:"source"`   // the repository host, or "upload"
	Verified    bool        `json:"verified"` // covered by a repository signature
	SHA256      string      `json:"sha256"`   // of the package file
	Extensions  []Extension `json:"extensions,omitempty"`
	Libraries   []string    `json:"libraries,omitempty"` // in PostgreSQL's library directory
	PGMajors    []int       `json:"pg_majors,omitempty"`
	// Requested tells a package someone asked for from a dependency.
	Requested bool `json:"requested,omitempty"`

	Digest string `json:"digest,omitempty"`  // the compressed layer
	DiffID string `json:"diff_id,omitempty"` // the uncompressed layer
	Size   int64  `json:"size,omitempty"`
}

// ID is name=version.
func (p Package) ID() string { return p.Name + "=" + p.Version }

// Has reports whether the package carries an extension.
func (p Package) Has(ext string) bool {
	return slices.ContainsFunc(p.Extensions, func(e Extension) bool { return e.Name == ext })
}

// Limits on one package file and what it unpacks to.
const (
	maxPackage  = 1 << 30
	maxUnpacked = 4 << 30
)

var (
	pkgNameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9+.-]{1,127}$`)
	extPathRE = regexp.MustCompile(`^usr/share/postgresql/(\d+)/extension/([a-z0-9_][a-z0-9_-]*)\.control$`)
	libPathRE = regexp.MustCompile(`^usr/lib/postgresql/(\d+)/lib/([A-Za-z0-9_.+-]+)\.so$`)
	extNameRE = regexp.MustCompile(`^[a-z0-9_][a-z0-9_-]{0,62}$`)
)

// decompress opens gzip, xz, zstd or plain data by its first bytes.
func decompress(r io.Reader) (io.Reader, func(), error) {
	br := bufio.NewReaderSize(r, 1<<16)
	head, _ := br.Peek(6)
	switch {
	case bytes.HasPrefix(head, []byte{0x1f, 0x8b}):
		zr, err := gzip.NewReader(br)
		if err != nil {
			return nil, nil, err
		}
		return zr, func() { zr.Close() }, nil
	case bytes.HasPrefix(head, []byte{0x28, 0xb5, 0x2f, 0xfd}):
		zr, err := zstd.NewReader(br)
		if err != nil {
			return nil, nil, err
		}
		return zr, zr.Close, nil
	case bytes.Equal(head, []byte{0xfd, '7', 'z', 'X', 'Z', 0}):
		zr, err := xz.NewReader(br, xz.DefaultDictMax)
		if err != nil {
			return nil, nil, err
		}
		return zr, func() {}, nil
	}
	return br, func() {}, nil
}

// stanza is one paragraph of a Debian control file, keys as written.
type stanza map[string]string

// readStanzas calls f for every paragraph; f returning false stops.
func readStanzas(r io.Reader, f func(stanza) bool) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 1<<16), 8<<20)
	cur, last := stanza{}, ""
	for sc.Scan() {
		line := sc.Text()
		switch {
		case strings.TrimSpace(line) == "":
			if len(cur) > 0 && !f(cur) {
				return nil
			}
			cur, last = stanza{}, ""
		case line[0] == ' ' || line[0] == '\t':
			if last != "" {
				cur[last] += "\n" + strings.TrimSpace(line)
			}
		default:
			k, v, ok := strings.Cut(line, ":")
			if !ok {
				continue
			}
			last = k
			cur[k] = strings.TrimSpace(v)
		}
	}
	if len(cur) > 0 {
		f(cur)
	}
	return sc.Err()
}

func firstLine(s string) string {
	l, _, _ := strings.Cut(s, "\n")
	return l
}

// Built is a package with its layer file.
type Built struct {
	Package
	LayerPath string `json:"-"`
}

// BuildDeb reads a .deb file and writes its files as a gzip layer into dir.
func BuildDeb(file, dir string) (*Built, error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if st.Size() > maxPackage {
		return nil, errors.New("the package is larger than 1 GiB")
	}
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return nil, err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	br := bufio.NewReaderSize(f, 1<<16)
	magic := make([]byte, 8)
	if _, err := io.ReadFull(br, magic); err != nil || string(magic) != "!<arch>\n" {
		return nil, errors.New("not a Debian package")
	}
	b := &Built{Package: Package{SHA256: hex.EncodeToString(h.Sum(nil))}}
	for {
		hdr := make([]byte, 60)
		if _, err := io.ReadFull(br, hdr); err != nil {
			return nil, errors.New("the Debian package has no data archive")
		}
		name := strings.TrimSuffix(strings.TrimSpace(string(hdr[:16])), "/")
		size, err := strconv.ParseInt(strings.TrimSpace(string(hdr[48:58])), 10, 64)
		if err != nil || size < 0 || string(hdr[58:]) != "`\n" {
			return nil, errors.New("damaged Debian package")
		}
		member := io.LimitReader(br, size)
		switch {
		case strings.HasPrefix(name, "control.tar"):
			if err := b.readControl(member); err != nil {
				return nil, err
			}
		case strings.HasPrefix(name, "data.tar"):
			if b.Name == "" {
				return nil, errors.New("damaged Debian package: data before control")
			}
			zr, done, err := decompress(member)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", b.Name, err)
			}
			defer done()
			return b, b.writeLayer(dir, tarEntries(zr))
		}
		if _, err := io.Copy(io.Discard, member); err != nil {
			return nil, err
		}
		if size%2 == 1 {
			if _, err := br.Discard(1); err != nil {
				return nil, errors.New("damaged Debian package")
			}
		}
	}
}

func (b *Built) readControl(r io.Reader) error {
	zr, done, err := decompress(r)
	if err != nil {
		return err
	}
	defer done()
	tr := tar.NewReader(zr)
	for {
		hdr, err := tr.Next()
		if err != nil {
			return errors.New("damaged Debian package: no control file")
		}
		if path.Clean(hdr.Name) != "control" {
			continue
		}
		err = readStanzas(io.LimitReader(tr, 1<<20), func(s stanza) bool {
			b.fill(s)
			return false
		})
		if err != nil {
			return err
		}
		if !pkgNameRE.MatchString(b.Name) || b.Version == "" || strings.ContainsAny(b.Version, " /\\") {
			return fmt.Errorf("invalid package name or version %q %q", b.Name, b.Version)
		}
		return nil
	}
}

func (p *Package) fill(s stanza) {
	p.Name, p.Version, p.Arch = s["Package"], s["Version"], s["Architecture"]
	p.Description = firstLine(s["Description"])
	p.Depends, p.Provides = s["Depends"], s["Provides"]
	if pre := s["Pre-Depends"]; pre != "" {
		p.Depends = strings.Trim(pre+", "+p.Depends, ", ")
	}
}

// entry is one file of a package.
type entry struct {
	name     string
	mode     int64
	size     int64
	link     string
	typeflag byte
	hdr      *tar.Header
	data     io.Reader
}

type entries func(yield func(entry) error) error

func tarEntries(r io.Reader) entries {
	return func(yield func(entry) error) error {
		tr := tar.NewReader(r)
		for {
			hdr, err := tr.Next()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return fmt.Errorf("read package files: %w", err)
			}
			if err := yield(entry{name: hdr.Name, mode: hdr.Mode, size: hdr.Size, link: hdr.Linkname, typeflag: hdr.Typeflag, hdr: hdr, data: tr}); err != nil {
				return err
			}
		}
	}
}

// layerPath maps a path of a package to its path in the image: /lib, /bin
// and /sbin are links to /usr there, and a layer entry under them would
// replace the link. It returns "" for files the image does not need.
func layerPath(name string) (string, error) {
	p := path.Clean(strings.TrimPrefix(strings.TrimPrefix(name, "./"), "/"))
	if p == "." {
		return "", nil
	}
	if p == ".." || strings.HasPrefix(p, "../") {
		return "", fmt.Errorf("unsafe path %q", name)
	}
	if strings.HasPrefix(path.Base(p), ".wh.") {
		return "", fmt.Errorf("unsafe path %q", name)
	}
	for _, d := range []string{"lib/", "lib64/", "bin/", "sbin/"} {
		if strings.HasPrefix(p, d) {
			p = "usr/" + p
		}
	}
	for _, d := range []string{"usr/share/doc/", "usr/share/man/", "usr/share/locale/", "usr/share/lintian/", "usr/share/info/", "usr/share/doc-base/", "usr/share/bug/"} {
		if strings.HasPrefix(p, d) {
			return "", nil
		}
	}
	for _, d := range []string{"usr/", "etc/", "opt/"} {
		if strings.HasPrefix(p, d) {
			return p, nil
		}
	}
	return "", nil // var/, run/ and the like
}

// writeLayer writes the files as a gzip tar and records extensions and
// libraries. Directories are left out (the runtime creates missing parents;
// existing ones keep their owner and mode), setuid bits are dropped and
// everything belongs to root.
func (b *Built) writeLayer(dir string, files entries) (err error) {
	out, err := os.CreateTemp(dir, "layer-*.tar.gz")
	if err != nil {
		return err
	}
	b.LayerPath = out.Name()
	defer func() {
		if err != nil {
			out.Close()
			os.Remove(b.LayerPath)
		}
	}()
	comp, plain := sha256.New(), sha256.New()
	zw := gzip.NewWriter(io.MultiWriter(out, comp))
	tw := tar.NewWriter(io.MultiWriter(zw, plain))
	controls := map[string]Extension{}
	libs := map[string]bool{}
	majors := map[int]bool{}
	seen := map[string]bool{}
	var total int64
	err = files(func(e entry) error {
		p, err := layerPath(e.name)
		if err != nil || p == "" {
			return err
		}
		h := &tar.Header{Name: p, Mode: e.mode & 0o755, Format: tar.FormatPAX}
		if e.hdr != nil {
			h.ModTime = e.hdr.ModTime
		}
		switch e.typeflag {
		case tar.TypeDir:
			return nil
		case tar.TypeSymlink:
			h.Typeflag, h.Linkname, h.Mode = tar.TypeSymlink, e.link, 0o777
		case tar.TypeLink:
			target, err := layerPath(e.link)
			if err != nil {
				return err
			}
			if !seen[target] {
				return nil // its target was left out
			}
			h.Typeflag, h.Linkname = tar.TypeLink, target
		case tar.TypeReg:
			h.Typeflag, h.Size = tar.TypeReg, e.size
			if total += e.size; total > maxUnpacked {
				return errors.New("the package unpacks to more than 4 GiB")
			}
		default:
			return fmt.Errorf("%s: unsupported file type", e.name)
		}
		seen[p] = true
		if err := tw.WriteHeader(h); err != nil {
			return err
		}
		if m := libPathRE.FindStringSubmatch(p); m != nil {
			v, _ := strconv.Atoi(m[1])
			majors[v], libs[m[2]] = true, true
		}
		if h.Typeflag != tar.TypeReg {
			return nil
		}
		if m := extPathRE.FindStringSubmatch(p); m != nil && e.size < 1<<20 {
			body, err := io.ReadAll(e.data)
			if err != nil {
				return err
			}
			x := parseControl(m[2], body)
			x.PGMajor, _ = strconv.Atoi(m[1])
			// Version-specific control files (name--1.0.control) do not match extNameRE.
			if !strings.Contains(m[2], "--") {
				controls[m[1]+"/"+m[2]] = x
				majors[x.PGMajor] = true
			}
			_, err = tw.Write(body)
			return err
		}
		_, err = io.Copy(tw, e.data)
		return err
	})
	if err != nil {
		return fmt.Errorf("%s: %w", b.Name, err)
	}
	// The record scanners of distroless images read (dpkg's own status file
	// belongs to the base image).
	rec := []byte(fmt.Sprintf("Package: %s\nStatus: install ok installed\nVersion: %s\nArchitecture: %s\nDepends: %s\nProvides: %s\nDescription: %s\n",
		b.Name, b.Version, b.Arch, oneLine(b.Depends), oneLine(b.Provides), b.Description))
	if err = tw.WriteHeader(&tar.Header{Name: "var/lib/dpkg/status.d/" + b.Name, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(rec))}); err != nil {
		return err
	}
	if _, err = tw.Write(rec); err != nil {
		return err
	}
	if err = tw.Close(); err != nil {
		return err
	}
	if err = zw.Close(); err != nil {
		return err
	}
	st, err := out.Stat()
	if err != nil {
		return err
	}
	if err = out.Close(); err != nil {
		return err
	}
	b.Size = st.Size()
	b.Digest = "sha256:" + hex.EncodeToString(comp.Sum(nil))
	b.DiffID = "sha256:" + hex.EncodeToString(plain.Sum(nil))
	for _, x := range controls {
		b.Extensions = append(b.Extensions, x)
	}
	sort.Slice(b.Extensions, func(i, j int) bool {
		if b.Extensions[i].Name != b.Extensions[j].Name {
			return b.Extensions[i].Name < b.Extensions[j].Name
		}
		return b.Extensions[i].PGMajor < b.Extensions[j].PGMajor
	})
	for l := range libs {
		b.Libraries = append(b.Libraries, l)
	}
	sort.Strings(b.Libraries)
	for m := range majors {
		b.PGMajors = append(b.PGMajors, m)
	}
	sort.Ints(b.PGMajors)
	return nil
}

func oneLine(s string) string { return strings.ReplaceAll(s, "\n", " ") }

// parseControl reads name = 'value' lines of an extension control file.
func parseControl(name string, b []byte) Extension {
	x := Extension{Name: name}
	for _, line := range strings.Split(string(b), "\n") {
		k, v, ok := strings.Cut(line, "=")
		if !ok || strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		v = strings.TrimSpace(v)
		if strings.HasPrefix(v, "'") {
			// '' inside quotes is one quote.
			body := strings.ReplaceAll(v[1:], "''", "\x00")
			if i := strings.Index(body, "'"); i >= 0 {
				body = body[:i]
			}
			v = strings.ReplaceAll(body, "\x00", "'")
		} else {
			v, _, _ = strings.Cut(v, "#")
			v = strings.TrimSpace(v)
		}
		switch strings.TrimSpace(k) {
		case "default_version":
			x.Version = v
		case "comment":
			x.Comment = v
		case "requires":
			for _, r := range strings.Split(v, ",") {
				if r = strings.TrimSpace(r); r != "" {
					x.Requires = append(x.Requires, r)
				}
			}
		case "module_pathname":
			x.Library = strings.TrimSuffix(path.Base(v), ".so")
		}
	}
	return x
}

// ReadUpload turns an uploaded file into layers. It takes a .deb, an
// archive (tar, tar.gz, tar.xz, tar.zst or zip) of .deb files, such as
// `pgforge extension fetch` writes, or an archive with the extension's own files
// (.control, .sql, .so), which need the PostgreSQL major they are for.
func ReadUpload(file, name string, major int, dir string) ([]*Built, error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	head := make([]byte, 8)
	n, _ := io.ReadFull(f, head)
	head = head[:n]
	if string(head) == "!<arch>\n" {
		b, err := BuildDeb(file, dir)
		if err != nil {
			return nil, err
		}
		b.Requested, b.Source = true, "upload"
		return []*Built{b}, nil
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	var files entries
	if bytes.HasPrefix(head, []byte("PK\x03\x04")) {
		st, err := f.Stat()
		if err != nil {
			return nil, err
		}
		zr, err := zip.NewReader(f, st.Size())
		if err != nil {
			return nil, err
		}
		files = zipEntries(zr)
	} else {
		r, done, err := decompress(f)
		if err != nil {
			return nil, err
		}
		defer done()
		files = tarEntries(r)
	}
	scratch, err := os.MkdirTemp(dir, "upload-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(scratch)
	return readArchive(files, name, major, scratch, dir)
}

func zipEntries(zr *zip.Reader) entries {
	return func(yield func(entry) error) error {
		for _, f := range zr.File {
			if !f.Mode().IsRegular() {
				continue
			}
			rc, err := f.Open()
			if err != nil {
				return err
			}
			err = yield(entry{name: f.Name, mode: int64(f.Mode().Perm()), size: int64(f.UncompressedSize64), typeflag: tar.TypeReg, data: rc})
			rc.Close()
			if err != nil {
				return err
			}
		}
		return nil
	}
}

// readArchive unpacks what matters of an archive and builds its layers.
func readArchive(files entries, name string, major int, scratch, dir string) ([]*Built, error) {
	type raw struct{ target, file string }
	var debs []string
	var raws []raw
	requested := map[string]bool{}
	hasManifest := false
	var total int64
	i := 0
	save := func(e entry) (string, error) {
		if total += e.size; e.size > maxPackage || total > maxUnpacked {
			return "", errors.New("the archive is too large")
		}
		i++
		p := filepath.Join(scratch, strconv.Itoa(i))
		out, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		if err != nil {
			return "", err
		}
		// The size in a zip header is only a claim: never write past it.
		_, err = io.Copy(out, io.LimitReader(e.data, e.size))
		if cerr := out.Close(); err == nil {
			err = cerr
		}
		return p, err
	}
	err := files(func(e entry) error {
		base := path.Base(e.name)
		if e.typeflag != tar.TypeReg || strings.HasPrefix(base, ".") {
			return nil
		}
		switch ext := path.Ext(base); {
		case base == RequestedFile:
			b, err := io.ReadAll(io.LimitReader(e.data, 1<<16))
			if err != nil {
				return err
			}
			hasManifest = true
			for _, n := range strings.Fields(string(b)) {
				requested[n] = true
			}
		case ext == ".deb":
			p, err := save(e)
			if err != nil {
				return err
			}
			debs = append(debs, p)
		case ext == ".control" || ext == ".sql" || ext == ".so":
			target := path.Clean(strings.TrimPrefix(strings.TrimPrefix(e.name, "./"), "/"))
			if j := strings.Index(target, "usr/"); j >= 0 && strings.Contains(target, "postgresql/") {
				target = target[j:] // the tree of make install DESTDIR=...
			} else if major == 0 {
				return errNeedMajor
			} else if ext == ".so" {
				target = fmt.Sprintf("usr/lib/postgresql/%d/lib/%s", major, base)
			} else {
				target = fmt.Sprintf("usr/share/postgresql/%d/extension/%s", major, base)
			}
			p, err := save(e)
			if err != nil {
				return err
			}
			raws = append(raws, raw{target, p})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	switch {
	case len(debs) > 0:
		var out []*Built
		for _, d := range debs {
			b, err := BuildDeb(d, dir)
			if err != nil {
				return nil, err
			}
			b.Source = "upload"
			b.Requested = !hasManifest && len(b.PGMajors) > 0 || requested[b.Name]
			out = append(out, b)
		}
		return out, nil
	case len(raws) == 0:
		return nil, errors.New("no .deb package and no extension files (.control, .sql, .so) in the archive")
	}
	sort.Slice(raws, func(i, j int) bool { return raws[i].target < raws[j].target })
	b := &Built{Package: Package{Name: "raw", Version: "0", Arch: "all", Source: "upload", Requested: true}}
	sum := sha256.New()
	for _, r := range raws {
		body, err := os.ReadFile(r.file)
		if err != nil {
			return nil, err
		}
		fmt.Fprintf(sum, "%s\x00%x\n", r.target, sha256.Sum256(body))
		if m := extPathRE.FindStringSubmatch(r.target); m != nil && !strings.Contains(m[2], "--") && b.Name == "raw" {
			x := parseControl(m[2], body)
			b.Name, b.Description = "upload-"+strings.ReplaceAll(m[2], "_", "-")+"-pg"+m[1], x.Comment
			if x.Version != "" {
				b.Version = regexp.MustCompile(`[^A-Za-z0-9.+~-]`).ReplaceAllString(x.Version, ".")
			}
		}
		if strings.HasSuffix(r.target, ".so") {
			arch, err := elfArch(r.file)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", r.target, err)
			}
			if b.Arch != "all" && b.Arch != arch {
				return nil, errors.New("the archive mixes libraries of two architectures")
			}
			b.Arch = arch
		}
	}
	if b.Name == "raw" {
		return nil, errors.New("the archive has no .control file")
	}
	b.SHA256 = hex.EncodeToString(sum.Sum(nil))
	err = b.writeLayer(dir, func(yield func(entry) error) error {
		for _, r := range raws {
			f, err := os.Open(r.file)
			if err != nil {
				return err
			}
			st, err := f.Stat()
			if err == nil {
				err = yield(entry{name: r.target, mode: 0o644, size: st.Size(), typeflag: tar.TypeReg, data: f})
			}
			f.Close()
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return []*Built{b}, nil
}

// RequestedFile, in an archive of packages, names the packages someone
// asked for; the others are their dependencies.
const RequestedFile = "PGFORGE-REQUESTED"

var errNeedMajor = errors.New("the archive holds plain extension files; say which PostgreSQL major they were built for (pg_major)")

func elfArch(file string) (string, error) {
	f, err := elf.Open(file)
	if err != nil {
		return "", errors.New("not a shared library for Linux")
	}
	defer f.Close()
	switch f.Machine {
	case elf.EM_X86_64:
		return "amd64", nil
	case elf.EM_AARCH64:
		return "arm64", nil
	}
	return "", fmt.Errorf("unsupported architecture %s", f.Machine)
}
