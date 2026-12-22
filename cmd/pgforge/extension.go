package main

import (
	"archive/tar"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/nos486/pgforge/internal/controller"
	"github.com/nos486/pgforge/internal/extpkg"
)

func splitList(s string) []string {
	var out []string
	for _, x := range strings.Split(s, ",") {
		if x = strings.TrimSpace(x); x != "" {
			out = append(out, x)
		}
	}
	return out
}

// cmdExtension lists, adds and removes PostgreSQL extensions (docs/extensions.md).
func cmdExtension(args []string) error {
	const use = "usage: pgforge extension list|search|add|remove|upload|profile|fetch|build|sources ..."
	if len(args) == 0 {
		return errors.New(use)
	}
	sub := args[0]
	fs := flag.NewFlagSet("extension "+sub, flag.ExitOnError)
	api := newAPIFlags(fs)
	api.timeout = 10 * time.Minute // a plan may read the image and the package indexes
	cluster := fs.String("cluster", "", "cluster name")
	reason := fs.String("reason", "", "why (goes to the audit log)")
	dbs := fs.String("db", "", "databases, comma separated")
	pkg := fs.String("package", "", "add: package name, when it cannot be found by the extension's name")
	preload := fs.String("preload", "", "add: library it needs in shared_preload_libraries")
	upgrade := fs.Bool("upgrade", false, "add: replace an added package with its newest version")
	dry := fs.Bool("dry-run", false, "add: only show the plan")
	cascade := fs.Bool("cascade", false, "remove: also drop what depends on it")
	purge := fs.Bool("purge", false, "remove: also take the added package out of the image")
	major := fs.Int("pg", 0, "upload, build: PostgreSQL major")
	base := fs.String("base", "", "build: image to add the packages to")
	out := fs.String("o", "", "profile, fetch: output file")
	profile := fs.String("profile", "", "fetch: file written by extension profile")
	mirror := fs.String("mirror", "", "fetch, sources: NAME=URL,... (pgdg, timescale, debian, debian-security)")
	proxy := fs.String("proxy", "", "sources: HTTP proxy for downloads")
	off := fs.Bool("off", false, "sources: never download")
	on := fs.Bool("on", false, "sources: download from the repositories")
	fs.Parse(args[1:])
	needCluster := map[string]bool{"list": true, "search": true, "add": true, "remove": true, "profile": true}
	if needCluster[sub] && *cluster == "" {
		return errors.New("-cluster is required")
	}
	needReason := map[string]bool{"add": !*dry, "remove": true, "upload": true, "build": true}
	if needReason[sub] && *reason == "" {
		return errors.New("-reason is required")
	}
	hdr := map[string]string{"X-PGForge-Reason": *reason}
	mirrors := map[string]string{}
	for _, m := range splitList(*mirror) {
		k, v, ok := strings.Cut(m, "=")
		if !ok || extpkg.DefaultMirrors[k] == "" {
			return fmt.Errorf("-mirror %s: use pgdg, timescale, debian or debian-security =URL", m)
		}
		mirrors[k] = v
	}
	one := func() (string, error) {
		if fs.NArg() != 1 {
			return "", fmt.Errorf("name one %s after the flags", map[bool]string{true: "file", false: "extension"}[sub == "upload"])
		}
		return fs.Arg(0), nil
	}

	switch sub {
	case "list":
		var l struct {
			Extensions []controller.ExtensionInfo `json:"extensions"`
			Error      string                     `json:"error"`
			Registry   string                     `json:"registry_error"`
		}
		if err := api.call(http.MethodGet, clusterPath(*cluster, "/extensions"), nil, nil, &l); err != nil {
			return err
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "EXTENSION\tVERSION\tFROM\tDATABASES\tENABLING\tDESCRIPTION")
		for _, e := range l.Extensions {
			if fs.NArg() > 0 && !strings.Contains(e.Name+" "+strings.ToLower(e.Comment), strings.ToLower(fs.Arg(0))) {
				continue
			}
			var in []string
			for _, d := range e.Databases {
				in = append(in, d.Database)
			}
			how := "at once"
			if e.Restart {
				how = "rolling restart"
			}
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n", e.Name, e.Version, e.Origin, strings.Join(in, ","), how, e.Comment)
		}
		tw.Flush()
		for _, m := range []string{l.Error, l.Registry} {
			if m != "" {
				fmt.Fprintln(os.Stderr, m)
			}
		}
		fmt.Fprintln(os.Stderr, "more can be added: pgforge extension search -cluster "+*cluster)
		return nil
	case "search":
		var l struct {
			Packages []controller.OfferedPackage `json:"packages"`
			Problems []string                    `json:"problems"`
		}
		if err := api.call(http.MethodGet, clusterPath(*cluster, "/extensions/search?q="+url.QueryEscape(strings.Join(fs.Args(), " "))), nil, nil, &l); err != nil {
			return err
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "NAME\tVERSION\tSOURCE\tIN IMAGE\tDESCRIPTION")
		for _, p := range l.Packages {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%v\t%s\n", p.Short, p.Version, p.Source, p.InImage, p.Description)
		}
		tw.Flush()
		for _, m := range l.Problems {
			fmt.Fprintln(os.Stderr, m)
		}
		return nil
	case "add":
		name, err := one()
		if err != nil {
			return err
		}
		req := controller.ExtensionRequest{Name: name, Databases: splitList(*dbs), Package: *pkg, Preload: *preload, Upgrade: *upgrade}
		var p controller.ExtensionPlan
		if err := api.call(http.MethodPost, clusterPath(*cluster, "/extensions?dry_run=1"), nil, req, &p); err != nil {
			return err
		}
		for i, s := range p.Steps {
			fmt.Printf("%2d. %s\n", i+1, s)
		}
		for _, c := range p.Checks {
			fmt.Printf("  %-8s %s\n", c.Level, c.Message)
		}
		if p.Blocked {
			return errors.New("blocked")
		}
		if *dry || len(p.Steps) == 0 {
			return nil
		}
		var started jobStarted
		if err := api.call(http.MethodPost, clusterPath(*cluster, "/extensions"), hdr, req, &started); err != nil {
			return err
		}
		return api.follow(started.Job)
	case "remove":
		name, err := one()
		if err != nil {
			return err
		}
		var started jobStarted
		if err := api.call(http.MethodPost, clusterPath(*cluster, "/extensions/remove"), hdr,
			controller.ExtensionRemoveRequest{Name: name, Databases: splitList(*dbs), Cascade: *cascade, Purge: *purge, Confirm: name}, &started); err != nil {
			return err
		}
		return api.follow(started.Job)
	case "upload":
		file, err := one()
		if err != nil {
			return err
		}
		b, err := uploadFile(api, file, "", 16, map[string]any{"kind": "extension", "pg_major": *major})
		if err != nil {
			return err
		}
		if err := api.call(http.MethodPost, "/api/v1/bundles/"+b.ID+"/verify", hdr, nil, &b); err != nil {
			return err
		}
		if b, err = waitBundle(api, b.ID, controller.BundlePushed, controller.BundleRejected); err != nil {
			return err
		}
		if b.Status == controller.BundleRejected {
			return errors.New(b.Error)
		}
		for _, p := range b.Packages {
			var names []string
			for _, e := range p.Extensions {
				names = append(names, fmt.Sprintf("%s %s (PostgreSQL %d)", e.Name, e.Version, e.PGMajor))
			}
			fmt.Printf("%s %s: %s\n", p.Name, p.Version, strings.Join(names, ", "))
		}
		fmt.Fprintln(os.Stderr, "ready: pgforge extension add -cluster NAME -db DB -reason TEXT EXTENSION")
		return nil
	case "profile":
		var raw json.RawMessage
		if err := api.call(http.MethodGet, clusterPath(*cluster, "/extensions/profile"), nil, nil, &raw); err != nil {
			return err
		}
		if *out == "" {
			_, err := os.Stdout.Write(raw)
			return err
		}
		return os.WriteFile(*out, raw, 0o644)
	case "fetch":
		if *profile == "" || *out == "" || fs.NArg() == 0 {
			return errors.New("usage: pgforge extension fetch -profile FILE -o FILE EXTENSION ...")
		}
		return fetchExtensions(*profile, *out, mirrors, fs.Args())
	case "build":
		if *base == "" || *major == 0 || fs.NArg() == 0 {
			return errors.New("usage: pgforge extension build -base IMAGE -pg MAJOR -reason TEXT EXTENSION ...")
		}
		var started jobStarted
		if err := api.call(http.MethodPost, "/api/v1/extensions/images", hdr, controller.ExtensionImageRequest{Base: *base, PGMajor: *major, Names: fs.Args()}, &started); err != nil {
			return err
		}
		return api.follow(started.Job)
	case "sources":
		var src controller.ExtensionSources
		var cur struct {
			controller.ExtensionSources
			Defaults map[string]string `json:"defaults"`
		}
		if err := api.call(http.MethodGet, "/api/v1/extensions/sources", nil, nil, &cur); err != nil {
			return err
		}
		src = cur.ExtensionSources
		set := map[string]bool{}
		fs.Visit(func(f *flag.Flag) { set[f.Name] = true })
		if set["off"] || set["on"] || set["proxy"] || set["mirror"] {
			if *off || *on {
				src.Disabled = *off
			}
			if set["proxy"] {
				src.Proxy = *proxy
			}
			if src.Mirrors == nil {
				src.Mirrors = map[string]string{}
			}
			for k, v := range mirrors {
				src.Mirrors[k] = v
			}
			if err := api.call(http.MethodPut, "/api/v1/extensions/sources", nil, src, &src); err != nil {
				return err
			}
		}
		fmt.Printf("downloads: %v\n", map[bool]string{true: "off", false: "on"}[src.Disabled])
		if src.Proxy != "" {
			fmt.Println("proxy:", src.Proxy)
		}
		for _, n := range []string{"pgdg", "timescale", "debian", "debian-security"} {
			u := src.Mirrors[n]
			if u == "" {
				u = cur.Defaults[n]
			}
			fmt.Printf("%-16s %s\n", n, u)
		}
		return nil
	}
	return errors.New(use)
}

// fetchExtensions downloads extension packages and the dependencies the
// image lacks, on a machine with internet, into one archive to upload.
func fetchExtensions(profile, out string, mirrors map[string]string, names []string) error {
	raw, err := os.ReadFile(profile)
	if err != nil {
		return err
	}
	var p extpkg.Profile
	if err := json.Unmarshal(raw, &p); err != nil || p.Codename == "" || p.PGMajor == 0 {
		return fmt.Errorf("%s is not written by pgforge extension profile", profile)
	}
	ctx := context.Background()
	f := &extpkg.Fetcher{}
	exts, system := extpkg.Repos(p.Codename, mirrors)
	var ixs []*extpkg.Index
	for _, r := range exts {
		ix, err := f.Index(ctx, r, p.Arch, p.Keys, false)
		if err != nil {
			fmt.Fprintln(os.Stderr, "warning:", err)
			continue
		}
		ixs = append(ixs, ix)
	}
	if len(ixs) == 0 {
		return errors.New("no extension repository answers")
	}
	var requested []string
	for _, n := range names {
		a := extpkg.FindPackage(n, p.PGMajor, ixs)
		if a == nil {
			return fmt.Errorf("no repository has %s for PostgreSQL %d", n, p.PGMajor)
		}
		requested = append(requested, a.Name)
	}
	source := func(i int) (*extpkg.Index, error) {
		for i >= len(ixs) && len(system) > 0 {
			ix, err := f.Index(ctx, system[0], p.Arch, p.Keys, false)
			if err != nil {
				return nil, err
			}
			system, ixs = system[1:], append(ixs, ix)
		}
		if i < len(ixs) {
			return ixs[i], nil
		}
		return nil, nil
	}
	l, err := extpkg.Resolve(requested, p.Packages, source)
	if err != nil {
		return err
	}
	if len(l) == 0 {
		return errors.New("the image already has all of them")
	}
	tmp, err := os.MkdirTemp("", "pgforge-fetch-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	w, err := os.Create(out)
	if err != nil {
		return err
	}
	defer w.Close()
	tw := tar.NewWriter(w)
	list := strings.Join(requested, "\n") + "\n"
	if err := tw.WriteHeader(&tar.Header{Name: extpkg.RequestedFile, Mode: 0o644, Size: int64(len(list)), Typeflag: tar.TypeReg}); err != nil {
		return err
	}
	if _, err := io.WriteString(tw, list); err != nil {
		return err
	}
	for _, a := range l {
		fmt.Fprintf(os.Stderr, "%s %s (%d KiB)\n", a.Name, a.Version, a.Size>>10)
		file, err := f.Download(ctx, a, tmp)
		if err != nil {
			return err
		}
		if err := tw.WriteHeader(&tar.Header{Name: filepath.Base(a.Filename), Mode: 0o644, Size: a.Size, Typeflag: tar.TypeReg}); err != nil {
			return err
		}
		d, err := os.Open(file)
		if err != nil {
			return err
		}
		_, err = io.Copy(tw, d)
		d.Close()
		os.Remove(file)
		if err != nil {
			return err
		}
	}
	if err := tw.Close(); err != nil {
		return err
	}
	fmt.Fprintln(os.Stderr, "written; on the controller's side: pgforge extension upload -reason TEXT "+filepath.Base(out))
	return w.Close()
}
