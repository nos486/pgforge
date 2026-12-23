package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/nos486/pgforge/internal/controller"
)

// bundleUpload sends a bundle to the controller in chunks (resuming after
// an error), verifies it and, with -push, pushes its images to the registry:
//
//	pgforge bundle upload -reason "18.9" [-push] [-id ID] BUNDLE
func bundleUpload(args []string) error {
	fs := flag.NewFlagSet("bundle upload", flag.ExitOnError)
	api := newAPIFlags(fs)
	reason := fs.String("reason", "", "why (required, goes to the audit log)")
	push := fs.Bool("push", false, "push the images into the registry once verified")
	id := fs.String("id", "", "resume this upload")
	chunkMB := fs.Int("chunk-mb", 16, "chunk size in MiB")
	fs.Parse(args)
	if fs.NArg() != 1 || *reason == "" {
		return errors.New("usage: pgforge bundle upload -reason TEXT [-push] [-id ID] BUNDLE")
	}
	b, err := uploadFile(api, fs.Arg(0), *id, *chunkMB, map[string]any{})
	if err != nil {
		return err
	}
	hdr := map[string]string{"X-PGForge-Reason": *reason}
	if b.Status == controller.BundleUploading || b.Status == controller.BundleRejected {
		if err := api.call(http.MethodPost, "/api/v1/bundles/"+b.ID+"/verify", hdr, nil, &b); err != nil {
			return err
		}
		if b, err = waitBundle(api, b.ID, controller.BundleVerified, controller.BundleRejected); err != nil {
			return err
		}
		if b.Status == controller.BundleRejected {
			return fmt.Errorf("bundle rejected: %s", b.Error)
		}
		fmt.Printf("bundle %s verified: %s %s (%s), %d images, key %s\n", b.ID, b.Manifest.Name, b.Manifest.Version, b.Manifest.Arch, len(b.Images), b.Manifest.KeyID)
	}
	if !*push {
		return nil
	}
	if err := api.call(http.MethodPost, "/api/v1/bundles/"+b.ID+"/push", hdr, nil, &b); err != nil {
		return err
	}
	if b, err = waitBundle(api, b.ID, controller.BundlePushed, controller.BundlePushFailed); err != nil {
		return err
	}
	for _, im := range b.Images {
		if im.Pushed != nil {
			fmt.Printf("  %s -> %s\n", im.Ref, im.Pushed.Ref())
		} else {
			fmt.Printf("  %s: %s\n", im.Ref, im.Error)
		}
	}
	if b.Status != controller.BundlePushed {
		return errors.New(b.Error)
	}
	return nil
}

// uploadFile sends a file in chunks, resuming after an error; id continues
// an earlier upload, fields go with the request that starts a new one.
func uploadFile(api *apiClient, path, id string, chunkMB int, fields map[string]any) (controller.BundleState, error) {
	var b controller.BundleState
	f, err := os.Open(path)
	if err != nil {
		return b, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return b, err
	}
	fields["file_name"], fields["size"] = filepath.Base(path), st.Size()
	if id == "" {
		if err := api.call(http.MethodPost, "/api/v1/bundles", nil, fields, &b); err != nil {
			return b, err
		}
		fmt.Fprintf(os.Stderr, "upload %s started\n", b.ID)
	} else if err := api.call(http.MethodGet, "/api/v1/bundles/"+url.PathEscape(id), nil, nil, &b); err != nil {
		return b, err
	}
	if b.Size != st.Size() {
		return b, fmt.Errorf("the upload expects %d bytes; the file has %d", b.Size, st.Size())
	}
	chunk := make([]byte, max(chunkMB, 1)<<20)
	failures := 0
	for b.Status == controller.BundleUploading && b.Received < b.Size {
		n, err := f.ReadAt(chunk[:min(int64(len(chunk)), b.Size-b.Received)], b.Received)
		if err != nil && err != io.EOF {
			return b, err
		}
		var out struct {
			Received int64 `json:"received"`
		}
		err = api.call(http.MethodPut, "/api/v1/bundles/"+b.ID+"/data?offset="+strconv.FormatInt(b.Received, 10), nil, chunk[:n], &out)
		if err != nil {
			if failures++; failures > 5 {
				return b, fmt.Errorf("%w (resume with -id %s)", err, b.ID)
			}
			fmt.Fprintf(os.Stderr, "chunk at %d failed, resuming: %v\n", b.Received, err)
			time.Sleep(time.Duration(failures) * 2 * time.Second)
			if err := api.call(http.MethodGet, "/api/v1/bundles/"+b.ID, nil, nil, &b); err != nil {
				return b, err
			}
			continue
		}
		failures = 0
		b.Received = out.Received
		fmt.Fprintf(os.Stderr, "\r%d / %d MiB", b.Received>>20, b.Size>>20)
	}
	fmt.Fprintln(os.Stderr)
	return b, nil
}

func waitBundle(api *apiClient, id string, done ...string) (controller.BundleState, error) {
	for {
		var b controller.BundleState
		if err := api.call(http.MethodGet, "/api/v1/bundles/"+id, nil, nil, &b); err != nil {
			return b, err
		}
		for _, d := range done {
			if b.Status == d {
				return b, nil
			}
		}
		time.Sleep(2 * time.Second)
	}
}

func bundleList(args []string) error {
	fs := flag.NewFlagSet("bundle list", flag.ExitOnError)
	api := newAPIFlags(fs)
	fs.Parse(args)
	var l []controller.BundleState
	if err := api.call(http.MethodGet, "/api/v1/bundles", nil, nil, &l); err != nil {
		return err
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tFILE\tSTATUS\tVERSION\tPOSTGRES\tIMAGES\tUPLOADED")
	for _, b := range l {
		ver, pg := "", ""
		if b.Manifest != nil {
			ver, pg = b.Manifest.Version, b.Manifest.Components["postgres"]
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%d\t%s\n", b.ID, b.FileName, b.Status, ver, pg, len(b.Images), b.Created.Local().Format("2006-01-02 15:04"))
	}
	return tw.Flush()
}

// cmdUpdate plans and runs rolling image updates (plan §11.22a):
//
//	pgforge update plan|run -cluster C -bundle ID [-agents-only] | -to-version N | -resume [-ack-collation] [-reason TEXT]
//	pgforge update status -cluster C
//	pgforge update extensions -cluster C [-run -reason TEXT] [-restore-point NAME]
func cmdUpdate(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: pgforge update plan|run|status|extensions -cluster NAME ...")
	}
	sub := args[0]
	fs := flag.NewFlagSet("update "+sub, flag.ExitOnError)
	api := newAPIFlags(fs)
	cluster := fs.String("cluster", "", "cluster name")
	bundleID := fs.String("bundle", "", "pushed bundle whose images to roll out")
	toVersion := fs.Int("to-version", 0, "roll the images of this earlier version out (rollback)")
	resume := fs.Bool("resume", false, "finish the last image update after a failure")
	agentsOnly := fs.Bool("agents-only", false, "with -bundle: update only the PGForge agents, nothing else restarts")
	ack := fs.Bool("ack-collation", false, "accept a new base image (glibc/ICU) after planning the reindex")
	maxLag := fs.Int64("max-lag-bytes", 0, "lag at which an updated replica counts as caught up (default 16 MiB)")
	reason := fs.String("reason", "", "why (required to run, goes to the audit log)")
	runExt := fs.Bool("run", false, "extensions: run ALTER EXTENSION ... UPDATE (no way back)")
	rp := fs.String("restore-point", "", "extensions: name of the restore point created first")
	fs.Parse(args[1:])
	if *cluster == "" {
		return errors.New("-cluster is required")
	}
	switch sub {
	case "status":
		var out struct {
			Services []controller.ServiceImage `json:"services"`
		}
		if err := api.call(http.MethodGet, clusterPath(*cluster, "/update/status"), nil, nil, &out); err != nil {
			return err
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "SERVER\tSERVICE\tSTATE\tRUNNING\tWANTED")
		for _, s := range out.Services {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%v\t%v\n", s.Server, s.Project, s.State, s.Running, s.Want)
		}
		return tw.Flush()
	case "extensions":
		if !*runExt {
			var out struct {
				Pending    []controller.PendingExtension `json:"pending"`
				Collations []controller.CollationChange  `json:"collations"`
				NotReady   string                        `json:"not_ready"`
				Error      string                        `json:"error"`
			}
			if err := api.call(http.MethodGet, clusterPath(*cluster, "/update/extensions"), nil, nil, &out); err != nil {
				return err
			}
			for _, p := range out.Pending {
				fmt.Printf("%s.%s %s -> %s\n", p.Database, p.Name, p.Version, p.DefaultVersion)
			}
			for _, c := range out.Collations {
				fmt.Fprintf(os.Stderr, "%s needs a reindex: %s\n", c.Database, strings.Join(c.Collations, ", "))
			}
			for _, m := range []string{out.NotReady, out.Error} {
				if m != "" {
					fmt.Fprintln(os.Stderr, m)
				}
			}
			if len(out.Pending) > 0 {
				fmt.Fprintln(os.Stderr, "run with -run -reason TEXT; a restore point is created first and the images cannot be rolled back afterwards")
			}
			return nil
		}
		if *reason == "" {
			return errors.New("-reason is required")
		}
		var started jobStarted
		if err := api.call(http.MethodPost, clusterPath(*cluster, "/update/extensions"), map[string]string{"X-PGForge-Reason": *reason},
			controller.ExtensionUpdateRequest{RestorePoint: *rp}, &started); err != nil {
			return err
		}
		return api.follow(started.Job)
	}
	req := controller.UpdateRequest{Bundle: *bundleID, ToVersion: *toVersion, Resume: *resume, AgentsOnly: *agentsOnly, AckCollation: *ack, MaxLagBytes: *maxLag}
	switch sub {
	case "plan":
		q := url.Values{}
		if req.Bundle != "" {
			q.Set("bundle", req.Bundle)
		}
		if req.ToVersion > 0 {
			q.Set("to_version", strconv.Itoa(req.ToVersion))
		}
		if req.Resume {
			q.Set("resume", "1")
		}
		if req.AgentsOnly {
			q.Set("agents_only", "1")
		}
		if req.AckCollation {
			q.Set("ack_collation", "1")
		}
		var p controller.UpdatePlan
		if err := api.call(http.MethodGet, clusterPath(*cluster, "/update?"+q.Encode()), nil, nil, &p); err != nil {
			return err
		}
		for _, d := range p.Images {
			fmt.Printf("%-18s %s -> %s\n", d.Field, d.From, d.To)
		}
		fmt.Println("\nSteps:")
		for i, s := range p.Steps {
			fmt.Printf("%2d. %s\n", i+1, s)
		}
		fmt.Println("\nChecks:")
		for _, c := range p.Checks {
			fmt.Printf("  %-8s %s\n", c.Level, c.Message)
		}
		if p.Blocked {
			return errors.New("blocked")
		}
		return nil
	case "run":
		if *reason == "" {
			return errors.New("-reason is required")
		}
		var started jobStarted
		if err := api.call(http.MethodPost, clusterPath(*cluster, "/update"), map[string]string{"X-PGForge-Reason": *reason}, req, &started); err != nil {
			return err
		}
		fmt.Fprintf(os.Stderr, "updating %s to version %d (job %s)\n", *cluster, started.Version, started.Job)
		return api.follow(started.Job)
	}
	return fmt.Errorf("unknown update command %q", sub)
}
