package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
)

// cmdUpgrade drives a PostgreSQL major upgrade (plan §11.23b):
//
//	pgforge upgrade plan|rehearse|run -cluster main -to 19 [-reason TEXT]
//	pgforge upgrade continue|undo|finalize|rollback|drop -cluster main [-without NODE,...] -reason TEXT
func cmdUpgrade(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: pgforge upgrade plan|rehearse|run|continue|undo|finalize|rollback|drop -cluster NAME [-to MAJOR] [-without NODE,...] [-reason TEXT]")
	}
	fs := flag.NewFlagSet("upgrade "+args[0], flag.ExitOnError)
	api := newAPIFlags(fs)
	cluster := fs.String("cluster", "", "cluster name")
	to := fs.Int("to", 0, "target PostgreSQL major")
	bridge := fs.String("bridge-image", "", "image with both majors (default pgforge/postgres:<old>-to-<new>)")
	image := fs.String("image", "", "the new major's image (default pgforge/postgres:<new>)")
	keep := fs.String("keep-replica", "", "replica kept on the old major until finalize (default: the first replica that may lead; none: no way back)")
	ack := fs.Bool("ack-collation", false, "the reindex plan is ready: the order of text changes with the new image")
	without := fs.String("without", "", "dead servers to go on without, separated by commas (continue, undo, rollback)")
	reason := fs.String("reason", "", "why (required for every step but plan)")
	fs.Parse(args[1:])
	if *cluster == "" {
		return errors.New("-cluster is required")
	}
	body := map[string]any{"to": *to}
	for k, v := range map[string]string{"bridge_image": *bridge, "image": *image, "keep_replica": *keep} {
		if v != "" {
			body[k] = v
		}
	}
	if *ack {
		body["ack_collation"] = true
	}
	if args[0] == "plan" {
		q := url.Values{"to": {strconv.Itoa(*to)}}
		if *ack {
			q.Set("ack_collation", "1")
		}
		if *keep != "" {
			q.Set("keep_replica", *keep)
		}
		if *bridge != "" {
			q.Set("bridge_image", *bridge)
		}
		if *image != "" {
			q.Set("image", *image)
		}
		var out map[string]any
		if err := api.call(http.MethodGet, clusterPath(*cluster, "/upgrade?"+q.Encode()), nil, nil, &out); err != nil {
			return err
		}
		b, _ := json.MarshalIndent(out, "", "  ")
		fmt.Println(string(b))
		return nil
	}
	if *reason == "" {
		return errors.New("-reason is required")
	}
	hdr := map[string]string{"X-PGForge-Reason": *reason}
	if args[0] == "drop" {
		return api.call(http.MethodDelete, clusterPath(*cluster, "/upgrade"), hdr, nil, nil)
	}
	path := map[string]string{"continue": "/upgrade/continue", "undo": "/upgrade/undo", "rehearse": "/upgrade/rehearse", "run": "/upgrade", "finalize": "/upgrade/finalize", "rollback": "/upgrade/rollback"}[args[0]]
	if path == "" {
		return fmt.Errorf("unknown upgrade step %q", args[0])
	}
	if (args[0] == "rehearse" || args[0] == "run") && *to == 0 {
		return errors.New("-to is required")
	}
	if args[0] == "run" {
		c, err := storedVersion(api, *cluster)
		if err != nil {
			return err
		}
		hdr["If-Match"] = strconv.Itoa(c)
	}
	var in any
	if args[0] == "rehearse" || args[0] == "run" {
		in = body
	} else if *without != "" {
		in = map[string]any{"without": strings.Split(*without, ",")}
	}
	var started jobStarted
	if err := api.call(http.MethodPost, clusterPath(*cluster, path), hdr, in, &started); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "upgrade %s on %s (job %s)\n", args[0], *cluster, started.Job)
	return api.follow(started.Job)
}

func storedVersion(api *apiClient, cluster string) (int, error) {
	var row struct {
		Version int `json:"version"`
	}
	return row.Version, api.call(http.MethodGet, clusterPath(cluster, ""), nil, nil, &row)
}
