package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/nos486/pgforge/internal/bundle"
	"github.com/nos486/pgforge/internal/catalog"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/controller"
	"github.com/nos486/pgforge/internal/registry"
	"github.com/nos486/pgforge/internal/version"
)

func cmdCatalog(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: pgforge catalog gen|build ...")
	}
	fs := flag.NewFlagSet("catalog "+args[0], flag.ExitOnError)
	image := fs.String("image", "", "pgforge/postgres image to dump pg_settings from")
	dump := fs.String("dump", "", "pg_settings dump JSON (from pgforge-catalog-dump)")
	out := fs.String("o", "", "output catalog file, e.g. catalog/pg18.json")
	fs.Parse(args[1:])
	if *out == "" {
		return errors.New("-o is required")
	}
	var raw []byte
	var err error
	switch args[0] {
	case "gen":
		if *image == "" {
			return errors.New("-image is required")
		}
		cmd := exec.Command("docker", "run", "--rm", "--network", "none", *image, "pgforge-catalog-dump")
		cmd.Stderr = os.Stderr
		if raw, err = cmd.Output(); err != nil {
			return fmt.Errorf("docker run: %w", err)
		}
	case "build":
		if raw, err = os.ReadFile(*dump); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unknown catalog command %q", args[0])
	}
	var d catalog.Dump
	if err := json.Unmarshal(bytes.TrimSpace(raw), &d); err != nil {
		return fmt.Errorf("parse dump: %w", err)
	}
	meta, err := catalog.Metadata()
	if err != nil {
		return err
	}
	c, err := catalog.Build(d, meta)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(*out), 0o755); err != nil {
		return err
	}
	if err := c.Save(*out); err != nil {
		return err
	}
	fmt.Printf("catalog for PostgreSQL %s: %d parameters -> %s\n", c.ServerVersion, len(c.Params), *out)
	return nil
}

func cmdBundle(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: pgforge bundle keygen|build|verify|upload|list|install-images ...")
	}
	switch args[0] {
	case "keygen":
		return bundleKeygen(args[1:])
	case "build":
		return bundleBuild(args[1:])
	case "verify":
		return bundleVerify(args[1:])
	case "upload":
		return bundleUpload(args[1:])
	case "list":
		return bundleList(args[1:])
	case "install-images":
		return bundleInstallImages(args[1:])
	}
	return fmt.Errorf("unknown bundle command %q", args[0])
}

func bundleKeygen(args []string) error {
	fs := flag.NewFlagSet("bundle keygen", flag.ExitOnError)
	out := fs.String("out", "pgforge-signing", "output prefix (PREFIX.pub, PREFIX.key)")
	fs.Parse(args)
	pub, priv, err := bundle.GenerateKey()
	if err != nil {
		return err
	}
	if _, err := os.Stat(*out + ".key"); err == nil {
		return fmt.Errorf("%s.key exists; refusing to overwrite", *out)
	}
	if err := os.WriteFile(*out+".key", bundle.EncodeKey(priv), 0o600); err != nil {
		return err
	}
	if err := os.WriteFile(*out+".pub", bundle.EncodeKey(pub), 0o644); err != nil {
		return err
	}
	fmt.Printf("signing key %s (id %s)\n", *out, bundle.KeyID(pub))
	return nil
}

// bundleBuild assembles the offline bundle of plan §13 on an internet-connected
// build machine: binaries, compat.yaml, catalogs, docs and `docker save`d images,
// sealed with an ed25519 signature.
func bundleBuild(args []string) error {
	fs := flag.NewFlagSet("bundle build", flag.ExitOnError)
	keyPath := fs.String("key", "", "ed25519 signing key (from bundle keygen)")
	out := fs.String("o", "", "output file (default pgforge-bundle-<version>-<arch>.tar.zst)")
	compatPath := fs.String("compat", "compat.yaml", "compat.yaml")
	pg := fs.Int("pg", 18, "PostgreSQL major")
	arch := fs.String("arch", "amd64", "architecture")
	bins := fs.String("bin", "", "comma-separated binaries to include under bin/")
	catalogDir := fs.String("catalog", "catalog", "catalog directory")
	images := fs.String("images", "", "comma-separated image refs to docker save into images/")
	extra := fs.String("include", "", "comma-separated extra files or dirs (copied as-is, e.g. deploy,docs)")
	stageDir := fs.String("stage", "", "staging directory (default: temporary)")
	fs.Parse(args)

	if *keyPath == "" {
		return errors.New("-key is required")
	}
	kb, err := os.ReadFile(*keyPath)
	if err != nil {
		return err
	}
	priv, err := bundle.DecodePrivateKey(kb)
	if err != nil {
		return err
	}
	cf, err := compat.Load(*compatPath)
	if err != nil {
		return err
	}
	row, ok := cf.Find(*pg)
	if !ok {
		return fmt.Errorf("PostgreSQL %d is not in %s", *pg, *compatPath)
	}
	if *out == "" {
		*out = fmt.Sprintf("pgforge-bundle-%s-%s.tar.zst", version.Version, *arch)
	}
	dir := *stageDir
	if dir == "" {
		if dir, err = os.MkdirTemp("", "pgforge-bundle-"); err != nil {
			return err
		}
		defer os.RemoveAll(dir)
	}

	if err := copyFile(*compatPath, filepath.Join(dir, "compat.yaml"), 0o644); err != nil {
		return err
	}
	for _, b := range split(*bins) {
		if err := copyFile(b, filepath.Join(dir, "bin", filepath.Base(b)), 0o755); err != nil {
			return err
		}
	}
	if m, _ := filepath.Glob(filepath.Join(*catalogDir, "pg*.json")); len(m) > 0 {
		for _, p := range m {
			if err := copyFile(p, filepath.Join(dir, "catalog", filepath.Base(p)), 0o644); err != nil {
				return err
			}
		}
	} else {
		fmt.Fprintln(os.Stderr, "warning: no parameter catalog found in", *catalogDir)
	}
	for _, e := range split(*extra) {
		if err := copyTree(e, filepath.Join(dir, filepath.Base(e))); err != nil {
			return err
		}
	}
	var imgs []bundle.Image
	for _, ref := range split(*images) {
		img, err := saveImage(ref, dir, *arch)
		if err != nil {
			return err
		}
		imgs = append(imgs, img)
		fmt.Printf("saved %s (%s)\n", ref, img.Digest)
	}

	m, err := bundle.Seal(dir, bundle.Manifest{
		Name: "pgforge-bundle", Version: version.Version, Arch: *arch,
		MinControllerVersion: version.Version,
		Components: map[string]string{
			"compat_row": row.ID, "postgres": row.Postgres, "timescaledb": row.TimescaleDB,
			"postgis": row.PostGIS, "patroni": row.Patroni, "etcd": row.Etcd,
			"pgbouncer": row.PgBouncer, "pgbackrest": row.PgBackRest, "base_image": row.BaseImage,
		},
		Images: imgs,
	}, priv)
	if err != nil {
		return err
	}
	if err := bundle.Pack(dir, *out); err != nil {
		return err
	}
	fmt.Printf("bundle %s: %d files, %d images, signed by key %s\n", *out, len(m.Files), len(imgs), m.KeyID)
	return nil
}

// saveArgs is the docker save command. With the containerd image store (the
// default of Docker Desktop) an image pulled for another platform than the
// build machine's is only saved in full when the platform is named; engines
// before API 1.48 do not know the flag and do not need it.
func saveArgs(ref, arch, api string) []string {
	major, minor, _ := strings.Cut(strings.TrimSpace(api), ".")
	maj, _ := strconv.Atoi(major)
	mnr, _ := strconv.Atoi(minor)
	if maj > 1 || maj == 1 && mnr >= 48 {
		return []string{"save", "--platform", "linux/" + arch, ref}
	}
	return []string{"save", ref}
}

func saveImage(ref, dir, arch string) (bundle.Image, error) {
	out, err := exec.Command("docker", "image", "inspect", "--format", "{{.Id}} {{.Architecture}}", ref).Output()
	if err != nil {
		return bundle.Image{}, fmt.Errorf("image %s not found locally (build or pull it first): %w", ref, err)
	}
	id, got, _ := strings.Cut(strings.TrimSpace(string(out)), " ")
	if got != "" && got != arch {
		return bundle.Image{}, fmt.Errorf("image %s is built for %s, the bundle is for %s (build with DOCKER_DEFAULT_PLATFORM=linux/%s)", ref, got, arch, arch)
	}
	api, err := exec.Command("docker", "version", "--format", "{{.Server.APIVersion}}").Output()
	if err != nil {
		return bundle.Image{}, fmt.Errorf("docker version: %w", err)
	}
	name := strings.NewReplacer("/", "_", ":", "_", "@", "_").Replace(ref) + ".tar.zst"
	rel := "images/" + name
	target := filepath.Join(dir, "images", name)
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return bundle.Image{}, err
	}
	f, err := os.Create(target)
	if err != nil {
		return bundle.Image{}, err
	}
	defer f.Close()
	zw, err := zstd.NewWriter(f)
	if err != nil {
		return bundle.Image{}, err
	}
	cmd := exec.Command("docker", saveArgs(ref, arch, string(api))...)
	cmd.Stdout = zw
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return bundle.Image{}, fmt.Errorf("docker save %s: %w", ref, err)
	}
	if err := zw.Close(); err != nil {
		return bundle.Image{}, err
	}
	return bundle.Image{Ref: ref, Digest: id, File: rel}, f.Close()
}

func bundleVerify(args []string) error {
	fs := flag.NewFlagSet("bundle verify", flag.ExitOnError)
	pubs := fs.String("pub", "", "comma-separated trusted public keys")
	extract := fs.String("extract", "", "extract verified files into this directory")
	fs.Parse(args)
	if fs.NArg() < 1 || *pubs == "" {
		return errors.New("usage: pgforge bundle verify -pub KEY[,KEY] [-extract DIR] BUNDLE  (or every part of a split bundle, in order)")
	}
	var keys []ed25519.PublicKey
	for _, p := range split(*pubs) {
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		k, err := bundle.DecodePublicKey(b)
		if err != nil {
			return fmt.Errorf("%s: %w", p, err)
		}
		keys = append(keys, k)
	}
	var parts []io.Reader
	for _, p := range fs.Args() {
		f, err := os.Open(p)
		if err != nil {
			return err
		}
		defer f.Close()
		parts = append(parts, f)
	}
	m, err := bundle.VerifyReader(io.MultiReader(parts...), keys, *extract)
	if err != nil {
		return err
	}
	fmt.Printf("OK: %s %s (%s), %d files, %d images, key %s, created %s\n", m.Name, m.Version, m.Arch, len(m.Files), len(m.Images), m.KeyID, m.Created.Format("2006-01-02 15:04 MST"))
	return nil
}

// bundleInstallImages fills the internal registry from an unpacked bundle and
// records it as pushed. The installer runs it as root on the controller's
// host, after `bundle verify -extract` checked the files.
func bundleInstallImages(args []string) error {
	fs := flag.NewFlagSet("bundle install-images", flag.ExitOnError)
	data := fs.String("data", "/app/pgforge/data", "state directory of the controller")
	reg := fs.String("registry", "http://127.0.0.1:5001", "internal registry")
	fs.Parse(args)
	if fs.NArg() != 1 {
		return errors.New("usage: pgforge bundle install-images [-data DIR] [-registry URL] BUNDLE_DIR")
	}
	client := &registry.Client{Base: *reg, HTTP: &http.Client{Transport: &http.Transport{ResponseHeaderTimeout: 5 * time.Minute}}}
	var err error
	for i := 0; i < 15; i++ { // the registry has just been started
		if _, err = client.Repositories(context.Background()); err == nil {
			break
		}
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		return fmt.Errorf("the internal registry does not answer (docker logs registry): %w", err)
	}
	b := &controller.Bundles{Dir: filepath.Join(*data, "bundles"), Registry: client}
	st, err := b.PushInstalled(context.Background(), fs.Arg(0), func(im controller.BundleImage) {
		fmt.Printf("  %s:%s\n", im.Pushed.Repo, im.Pushed.Tag)
	})
	if err != nil {
		return err
	}
	// The controller runs as another user, which owns its state directory.
	if err := ownLike(*data, b.Dir, filepath.Join(b.Dir, st.ID)); err != nil {
		return err
	}
	fmt.Printf("bundle %s (%s): %d images in the registry\n", st.Manifest.Version, st.ID, len(st.Images))
	return nil
}

// ownLike gives dir's owner the paths and the files directly in them.
func ownLike(dir string, paths ...string) error {
	st, err := os.Stat(dir)
	if err != nil {
		return err
	}
	sys, ok := st.Sys().(*syscall.Stat_t)
	if !ok || os.Geteuid() != 0 {
		return nil
	}
	for _, p := range paths {
		l, _ := filepath.Glob(filepath.Join(p, "*"))
		for _, f := range append(l, p) {
			if err := os.Lchown(f, int(sys.Uid), int(sys.Gid)); err != nil {
				return err
			}
		}
	}
	return nil
}

func copyFile(src, dst string, mode os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}

func copyTree(src, dst string) error {
	st, err := os.Stat(src)
	if err != nil {
		return err
	}
	if !st.IsDir() {
		return copyFile(src, dst, st.Mode().Perm())
	}
	return filepath.Walk(src, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, p)
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		return copyFile(p, target, info.Mode().Perm())
	})
}
