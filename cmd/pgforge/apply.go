package main

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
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
	"time"

	"github.com/nos486/pgforge/internal/controller"
)

// errHeld means the controller holds the request for a second approver.
var errHeld = errors.New("sent for approval")

// apiClient talks to a running controller.
type apiClient struct {
	server, token, caFile *string
	hc                    *http.Client
	timeout               time.Duration // of one call; 0 is 60 seconds
}

// controllerData is the data directory of a controller installed on this server.
var controllerData = "/app/pgforge/data"

// localServer is the panel of a controller installed on this server.
const localServer = "https://127.0.0.1"

func newAPIFlags(fs *flag.FlagSet) *apiClient {
	server, cacert := "https://127.0.0.1:8443", ""
	// root on the controller server needs no settings: its certificate and
	// token are read from the data directory.
	if f, err := os.Open(filepath.Join(controllerData, "ca/ca.crt")); err == nil {
		_ = f.Close()
		server, cacert = localServer, f.Name()
	}
	return &apiClient{
		server: fs.String("server", envOr("PGFORGE_SERVER", server), "controller URL (or PGFORGE_SERVER)"),
		token:  fs.String("token", "", "API token (default: PGFORGE_TOKEN, or the admin token on the controller server)"), // not as the default: -help prints defaults
		caFile: fs.String("cacert", envOr("PGFORGE_CACERT", cacert), "CA certificate of the controller's TLS certificate (or PGFORGE_CACERT)"),
	}
}

// apiToken is the token to use: the flag, the environment, or, for the
// controller on this server only, its admin token.
func (a *apiClient) apiToken() string {
	if *a.token != "" {
		return *a.token
	}
	if t := os.Getenv("PGFORGE_TOKEN"); t != "" || *a.server != localServer {
		return t
	}
	b, _ := os.ReadFile(filepath.Join(controllerData, "admin.token"))
	return strings.TrimSpace(string(b))
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func (a *apiClient) call(method, path string, hdr map[string]string, in, out any) error {
	if a.hc == nil {
		tc := &tls.Config{MinVersion: tls.VersionTLS12}
		if *a.caFile != "" {
			b, err := os.ReadFile(*a.caFile)
			if err != nil {
				return err
			}
			tc.RootCAs = x509.NewCertPool()
			if !tc.RootCAs.AppendCertsFromPEM(b) {
				return errors.New("invalid -cacert")
			}
		}
		a.hc = &http.Client{Transport: &http.Transport{TLSClientConfig: tc}, Timeout: max(a.timeout, 60*time.Second)}
	}
	var body io.Reader
	rawIn, isRaw := in.([]byte)
	if isRaw {
		body = bytes.NewReader(rawIn)
	} else if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, *a.server+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+a.apiToken())
	if isRaw {
		req.Header.Set("Content-Type", "application/yaml")
	} else if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := a.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode == http.StatusAccepted {
		var held struct {
			Required bool `json:"approval_required"`
			Approval struct {
				ID      string `json:"id"`
				Summary string `json:"summary"`
			} `json:"approval"`
		}
		if json.Unmarshal(b, &held) == nil && held.Required {
			return fmt.Errorf("%w: %s (request %s); a second person approves it in the panel under Approvals",
				errHeld, held.Approval.Summary, held.Approval.ID)
		}
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("%s %s: HTTP %d: %s", method, path, resp.StatusCode, bytes.TrimSpace(b))
	}
	if out == nil {
		return nil
	}
	if p, ok := out.(*[]byte); ok {
		*p = b
		return nil
	}
	return json.Unmarshal(b, out)
}

// follow prints a job's events until it finishes.
func (a *apiClient) follow(id string) error {
	shown := 0
	for {
		var j controller.Job
		if err := a.call(http.MethodGet, "/api/v1/jobs/"+id, nil, nil, &j); err != nil {
			return err
		}
		for _, e := range j.Events[shown:] {
			node := e.Node
			if node == "" {
				node = "-"
			}
			fmt.Printf("%s  %-15s %-10s %-8s %s\n", e.Time.Local().Format("15:04:05"), e.Stage, node, e.Status, e.Detail)
		}
		shown = len(j.Events)
		if !j.Running {
			if j.Error != "" {
				return errors.New(j.Error)
			}
			if j.Primary != "" {
				fmt.Fprintf(os.Stderr, "done; primary is %s\n", j.Primary)
			} else {
				fmt.Fprintln(os.Stderr, "done")
			}
			return nil
		}
		time.Sleep(2 * time.Second)
	}
}

type jobStarted struct {
	Job     string `json:"job"`
	Version int    `json:"version"`
}

func clusterPath(name, suffix string) string {
	return "/api/v1/clusters/" + url.PathEscape(name) + suffix
}

// cmdApply asks the controller to roll a stored cluster version out and
// follows the job until it finishes.
func cmdApply(args []string) error {
	fs := flag.NewFlagSet("apply", flag.ExitOnError)
	api := newAPIFlags(fs)
	cluster := fs.String("cluster", "", "cluster name")
	ver := fs.Int("version", 0, "stored version to apply (default: latest)")
	reason := fs.String("reason", "", "why (required, goes to the audit log)")
	dry := fs.Bool("dry-run", false, "only say which servers would be added, removed or rebuilt")
	fs.Parse(args)
	if *cluster == "" || *reason == "" && !*dry {
		return errors.New("-cluster and -reason are required")
	}
	path := clusterPath(*cluster, "/apply")
	if *ver > 0 {
		path += "?version=" + strconv.Itoa(*ver)
	}
	if *dry {
		if *ver > 0 {
			path += "&dry_run=1"
		} else {
			path += "?dry_run=1"
		}
		var p controller.ApplyPlan
		if err := api.call(http.MethodPost, path, nil, nil, &p); err != nil {
			return err
		}
		fmt.Printf("version %d\n", p.Version)
		if p.Report.Blocked {
			fmt.Println("the validation report blocks this version (pgforge validate)")
		}
		if len(p.Steps) == 0 {
			fmt.Println("no server is added to etcd, removed or rebuilt")
		}
		for _, s := range p.Steps {
			fmt.Println("- " + s)
		}
		return nil
	}
	var started jobStarted
	if err := api.call(http.MethodPost, path, map[string]string{"X-PGForge-Reason": *reason}, nil, &started); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "applying %s version %d (job %s)\n", *cluster, started.Version, started.Job)
	return api.follow(started.Job)
}

// cmdConfig is the parameter editor on the command line (plan §8b.9):
//
//	pgforge config plan|set -cluster main [-node NAME] work_mem=64MB statement_timeout=
//	pgforge config rollback -cluster main -to 3
func cmdConfig(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: pgforge config plan|set|rollback ...")
	}
	sub := args[0]
	fs := flag.NewFlagSet("config "+sub, flag.ExitOnError)
	api := newAPIFlags(fs)
	cluster := fs.String("cluster", "", "cluster name")
	node := fs.String("node", "", "set per-node overrides on this server instead of cluster-wide values")
	reason := fs.String("reason", "", "why (required for set and rollback)")
	restart := fs.Bool("restart-now", false, "run the rolling restart right away if a parameter needs one")
	to := fs.Int("to", 0, "rollback: version whose parameters to restore")
	template := fs.String("template", "", "merge this stored parameter template (name=value arguments win)")
	positional := parseInterleaved(fs, args[1:])
	if *cluster == "" {
		return errors.New("-cluster is required")
	}
	cs := controller.ChangeSet{}
	switch sub {
	case "rollback":
		if *to <= 0 {
			return errors.New("-to VERSION is required")
		}
		cs.RollbackTo = *to
	case "plan", "set":
		kv := map[string]*string{}
		for _, a := range positional {
			k, v, ok := strings.Cut(a, "=")
			if !ok || k == "" {
				return fmt.Errorf("expected name=value, got %q (an empty value removes the setting)", a)
			}
			if v == "" {
				kv[k] = nil
			} else {
				v := v
				kv[k] = &v
			}
		}
		if len(kv) == 0 && *template == "" {
			return errors.New("give at least one name=value or -template NAME")
		}
		if *template != "" {
			if *node != "" {
				return errors.New("-template sets cluster-wide values; it cannot be combined with -node")
			}
			cs.Template = *template
		}
		if *node != "" {
			cs.Overrides = map[string]map[string]*string{*node: kv}
		} else {
			cs.Parameters = kv
		}
	default:
		return fmt.Errorf("unknown config command %q", sub)
	}

	var planned struct {
		BaseVersion int                         `json:"base_version"`
		Plan        json.RawMessage             `json:"plan"`
		Report      controller.ValidationReport `json:"report"`
	}
	if err := api.call(http.MethodPost, clusterPath(*cluster, "/config/plan"), nil, cs, &planned); err != nil {
		return err
	}
	var plan struct {
		Changes []struct {
			Name, Scope, Before, After, Apply string
		} `json:"changes"`
		Restart  bool     `json:"restart"`
		Order    string   `json:"order"`
		Problems []string `json:"problems"`
		Warnings []string `json:"warnings"`
	}
	_ = json.Unmarshal(planned.Plan, &plan)
	fmt.Printf("base version %d\n", planned.BaseVersion)
	for _, c := range plan.Changes {
		before, after := c.Before, c.After
		if before == "" {
			before = "(default)"
		}
		if after == "" {
			after = "(default)"
		}
		fmt.Printf("  %-8s %-32s %s -> %s  [%s]\n", c.Scope, c.Name, before, after, c.Apply)
	}
	if plan.Restart {
		fmt.Printf("  needs a rolling restart (%s)\n", plan.Order)
	}
	for _, w := range plan.Warnings {
		fmt.Println("  warning:", w)
	}
	for _, p := range plan.Problems {
		fmt.Println("  problem:", p)
	}
	for _, p := range planned.Report.Params {
		fmt.Printf("  %s: %s\n", p.Level, p.Message)
	}
	if sub == "plan" {
		return nil
	}
	if len(plan.Problems) > 0 || planned.Report.Blocked {
		return errors.New("the change set is blocked")
	}
	if *reason == "" {
		return errors.New("-reason is required")
	}
	path := clusterPath(*cluster, "/config/apply")
	if *restart {
		path += "?restart=now"
	}
	var started jobStarted
	hdr := map[string]string{"X-PGForge-Reason": *reason, "If-Match": strconv.Itoa(planned.BaseVersion)}
	if err := api.call(http.MethodPost, path, hdr, cs, &started); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "applying version %d (job %s)\n", started.Version, started.Job)
	return api.follow(started.Job)
}

// cmdRestart runs a rolling restart of members with a pending restart.
func cmdRestart(args []string) error {
	fs := flag.NewFlagSet("restart", flag.ExitOnError)
	api := newAPIFlags(fs)
	cluster := fs.String("cluster", "", "cluster name")
	reason := fs.String("reason", "", "why (required)")
	all := fs.Bool("all", false, "restart every member, not only those with a pending restart")
	primaryFirst := fs.Bool("primary-first", false, "restart the primary in place first (after lowering max_connections and similar)")
	fs.Parse(args)
	if *cluster == "" || *reason == "" {
		return errors.New("-cluster and -reason are required")
	}
	q := url.Values{}
	if *all {
		q.Set("all", "1")
	}
	if *primaryFirst {
		q.Set("order", "primary-first")
	}
	var started jobStarted
	if err := api.call(http.MethodPost, clusterPath(*cluster, "/restart?"+q.Encode()), map[string]string{"X-PGForge-Reason": *reason}, nil, &started); err != nil {
		return err
	}
	return api.follow(started.Job)
}

// parseInterleaved parses flags that may come before or after positional
// arguments ("config set work_mem=64MB -reason x").
func parseInterleaved(fs *flag.FlagSet, args []string) []string {
	var pos []string
	for {
		fs.Parse(args)
		args = fs.Args()
		if len(args) == 0 {
			return pos
		}
		pos = append(pos, args[0])
		args = args[1:]
	}
}
