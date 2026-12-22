package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/controller"
	"github.com/nos486/pgforge/internal/gitops"
)

// cmdGitOps plans or applies the cluster.yaml files of a git checkout
// (plan §17 item 7):
//
//	pgforge gitops plan -dir repo [-format text|markdown|json] [-o FILE] [-detailed-exitcode]
//	pgforge gitops apply -dir repo -reason TEXT [-cluster a,b] [-store-only]
//
// The controller makes the plan (POST /api/v1/gitops/plan), so the CLI needs
// no catalogs. Apply stores each pending cluster with If-Match set to the
// version the plan was made against, then rolls it out like `pgforge apply`
// (four-eyes rules apply). `gitops status|poll` talk to the controller's
// own poller.
func cmdGitOps(args []string) error {
	if len(args) == 0 || (args[0] != "plan" && args[0] != "apply") {
		return errors.New("usage: pgforge gitops plan|apply -dir DIR ... (or gitops status|poll)")
	}
	sub := args[0]
	fs := flag.NewFlagSet("gitops "+sub, flag.ExitOnError)
	api := newAPIFlags(fs)
	dir := fs.String("dir", ".", "git checkout (or any directory) with cluster.yaml / *.cluster.yaml files")
	source := fs.String("source", "", "revision shown in the plan (default: the checkout's HEAD commit)")
	format := fs.String("format", "text", "plan: text, markdown (for a merge request comment) or json")
	out := fs.String("o", "", "plan: write to this file")
	detailed := fs.Bool("detailed-exitcode", false, "plan: exit 0 when nothing changes, 2 when clusters would change, 1 on errors or blocked files")
	reason := fs.String("reason", "", "apply: why (required, goes to the audit log)")
	only := fs.String("cluster", "", "apply: only these clusters (comma-separated)")
	storeOnly := fs.Bool("store-only", false, "apply: store the new versions without rolling them out")
	noFollow := fs.Bool("no-follow", false, "apply: start the rollouts without following them")
	fs.Parse(args[1:])
	if sub == "apply" && *reason == "" {
		return errors.New("-reason is required")
	}

	files, err := gitops.ReadDir(*dir)
	if err != nil {
		return err
	}
	if *source == "" {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if c, err := (gitops.Repo{Dir: *dir}).Head(ctx, "HEAD"); err == nil {
			*source = "commit " + c.Short()
		}
		cancel()
	}
	var plan controller.GitOpsPlan
	if err := api.call(http.MethodPost, "/api/v1/gitops/plan", nil, controller.GitOpsRequest{Files: files, Source: *source}, &plan); err != nil {
		return err
	}

	if sub == "plan" {
		var text string
		switch *format {
		case "text":
			text = plan.Text()
		case "markdown", "md":
			text = plan.Markdown()
		case "json":
			b, _ := json.MarshalIndent(plan, "", "  ")
			text = string(b) + "\n"
		default:
			return fmt.Errorf("unknown -format %q", *format)
		}
		if *out != "" {
			err = os.WriteFile(*out, []byte(text), 0o644)
		} else {
			_, err = os.Stdout.WriteString(text)
		}
		switch {
		case err != nil:
			return err
		case !*detailed:
			return nil
		case plan.Blocked:
			return errors.New("the plan has blocked or invalid files")
		case plan.Pending > 0:
			os.Exit(2)
		}
		return nil
	}

	fmt.Fprint(os.Stderr, plan.Text())
	if plan.Blocked {
		return errors.New("apply refused: fix the blocked or invalid files first")
	}
	want := map[string]bool{}
	for _, c := range split(*only) {
		want[c] = true
	}
	why := "gitops: " + *reason
	if *source != "" {
		why = "gitops " + *source + ": " + *reason
	}
	var failed, held []string
	done := 0
	for _, cp := range plan.Clusters {
		if !cp.Pending() || (len(want) > 0 && !want[cp.Cluster]) {
			continue
		}
		var stored struct {
			Version int `json:"version"`
		}
		hdr := map[string]string{"X-PGForge-Reason": why, "If-Match": strconv.Itoa(cp.BaseVersion)}
		if err := api.call(http.MethodPut, clusterPath(cp.Cluster, ""), hdr, []byte(cp.Spec), &stored); err != nil {
			fmt.Fprintf(os.Stderr, "%s: %v\n", cp.Cluster, err)
			failed = append(failed, cp.Cluster)
			continue
		}
		fmt.Fprintf(os.Stderr, "%s: stored version %d\n", cp.Cluster, stored.Version)
		done++
		if *storeOnly {
			continue
		}
		var started jobStarted
		err := api.call(http.MethodPost, clusterPath(cp.Cluster, "/apply?version="+strconv.Itoa(stored.Version)),
			map[string]string{"X-PGForge-Reason": why}, nil, &started)
		switch {
		case errors.Is(err, errHeld):
			fmt.Fprintf(os.Stderr, "%s: %v\n", cp.Cluster, err)
			held = append(held, cp.Cluster)
			continue
		case err != nil:
			fmt.Fprintf(os.Stderr, "%s: rollout: %v\n", cp.Cluster, err)
			failed = append(failed, cp.Cluster)
			continue
		}
		fmt.Fprintf(os.Stderr, "%s: rolling out version %d (job %s)\n", cp.Cluster, stored.Version, started.Job)
		if *noFollow {
			continue
		}
		if err := api.follow(started.Job); err != nil {
			fmt.Fprintf(os.Stderr, "%s: rollout: %v\n", cp.Cluster, err)
			failed = append(failed, cp.Cluster)
		}
	}
	fmt.Fprintf(os.Stderr, "%d stored", done)
	if len(held) > 0 {
		fmt.Fprintf(os.Stderr, ", waiting for approval: %s", strings.Join(held, ", "))
	}
	fmt.Fprintln(os.Stderr)
	if len(failed) > 0 {
		return fmt.Errorf("failed: %s", strings.Join(failed, ", "))
	}
	return nil
}
