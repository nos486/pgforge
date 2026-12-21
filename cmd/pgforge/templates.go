package main

import (
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"

	"github.com/nos486/pgforge/internal/store"
)

// cmdTemplate manages parameter templates on the controller (plan §8b.6).
func cmdTemplate(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: pgforge template list|save|export|import|delete ...")
	}
	sub := args[0]
	fs := flag.NewFlagSet("template "+sub, flag.ExitOnError)
	api := newAPIFlags(fs)
	cluster := fs.String("cluster", "", "save: take the parameters of this cluster")
	desc := fs.String("description", "", "save: description")
	reason := fs.String("reason", "", "why (required for save, import and delete)")
	out := fs.String("o", "", "export: write to this file instead of stdout")
	name := fs.String("name", "", "import: store under this name")
	foreign := fs.Bool("allow-foreign", false, "import: accept a file that is unsigned or signed by another controller")
	replace := fs.Int("replace", 0, "save/import: replace the template at this version")
	pos := parseInterleaved(fs, args[1:])
	hdr := map[string]string{"X-PGForge-Reason": *reason}
	one := func() (string, error) {
		if len(pos) != 1 {
			return "", fmt.Errorf("template %s needs exactly one argument", sub)
		}
		return pos[0], nil
	}
	switch sub {
	case "list":
		var l []store.Template
		if err := api.call(http.MethodGet, "/api/v1/templates", nil, nil, &l); err != nil {
			return err
		}
		for _, t := range l {
			keys := make([]string, 0, len(t.Parameters))
			for k := range t.Parameters {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			fmt.Printf("%-24s v%-3d PG%d  %d parameters  %s\n", t.Name, t.Version, t.PGMajor, len(keys), t.Description)
		}
		return nil
	case "save":
		n, err := one()
		if err != nil {
			return err
		}
		if *cluster == "" {
			return errors.New("-cluster is required")
		}
		hdr["If-Match"] = strconv.Itoa(*replace)
		var res map[string]any
		if err := api.call(http.MethodPut, "/api/v1/templates/"+url.PathEscape(n), hdr, map[string]string{"from_cluster": *cluster, "description": *desc}, &res); err != nil {
			return err
		}
		fmt.Fprintf(os.Stderr, "stored %s version %v\n", n, res["version"])
		return nil
	case "export":
		n, err := one()
		if err != nil {
			return err
		}
		var b []byte
		if err := api.call(http.MethodGet, "/api/v1/templates/"+url.PathEscape(n)+"/export", nil, nil, &b); err != nil {
			return err
		}
		if *out == "" {
			_, err = os.Stdout.Write(b)
			return err
		}
		return os.WriteFile(*out, b, 0o644)
	case "import":
		f, err := one()
		if err != nil {
			return err
		}
		b, err := os.ReadFile(f)
		if err != nil {
			return err
		}
		q := url.Values{}
		if *name != "" {
			q.Set("name", *name)
		}
		if *foreign {
			q.Set("allow_foreign", "1")
		}
		hdr["If-Match"] = strconv.Itoa(*replace)
		var res map[string]any
		if err := api.call(http.MethodPost, "/api/v1/templates/import?"+q.Encode(), hdr, b, &res); err != nil {
			return err
		}
		fmt.Fprintf(os.Stderr, "imported %v version %v (%v)\n", res["name"], res["version"], res["signer"])
		return nil
	case "delete":
		n, err := one()
		if err != nil {
			return err
		}
		return api.call(http.MethodDelete, "/api/v1/templates/"+url.PathEscape(n), hdr, nil, nil)
	}
	return fmt.Errorf("unknown template command %q", sub)
}

// cmdExport writes a cluster's stored desired state (cluster.yaml).
func cmdExport(args []string) error {
	fs := flag.NewFlagSet("export", flag.ExitOnError)
	api := newAPIFlags(fs)
	cluster := fs.String("cluster", "", "cluster name")
	version := fs.Int("version", 0, "export this version instead of the current one")
	out := fs.String("o", "", "write to this file instead of stdout")
	fs.Parse(args)
	if *cluster == "" {
		return errors.New("-cluster is required")
	}
	path := clusterPath(*cluster, "/export")
	if *version > 0 {
		path += "?version=" + strconv.Itoa(*version)
	}
	var b []byte
	if err := api.call(http.MethodGet, path, nil, nil, &b); err != nil {
		return err
	}
	if *out == "" {
		_, err := os.Stdout.Write(b)
		return err
	}
	return os.WriteFile(*out, b, 0o644)
}
