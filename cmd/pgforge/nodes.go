package main

import (
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/controller"
	"github.com/nos486/pgforge/internal/spec"
)

// cmdNode adds, removes, replaces and lists nodes through the controller
// (plan §11.25):
//
//	pgforge node list -cluster main
//	pgforge node add -cluster main -name pg-node4 -ip 10.10.0.14 -roles db -reason "..." [-ssh-key KEY]
//	pgforge node remove -cluster main -name pg-node4 -reason "..." [-wipe]
//	pgforge node replace -cluster main -name pg-node2 [-ip NEW] -reason "..." [-ssh-key KEY]
func cmdNode(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: pgforge node list|add|remove|replace -cluster NAME ...")
	}
	sub := args[0]
	fs := flag.NewFlagSet("node "+sub, flag.ExitOnError)
	api := newAPIFlags(fs)
	cluster := fs.String("cluster", "", "cluster name")
	name := fs.String("name", "", "server name")
	ip := fs.String("ip", "", "server IP (add; replace: the new machine's IP if it changed)")
	roles := fs.String("roles", "db", "roles of a new server, comma separated (db, etcd, lb, ...)")
	ram := fs.Int("ram-mb", 0, "RAM of a new server in MB")
	cpus := fs.Int("cpus", 0, "CPUs of a new server")
	iface := fs.String("interface", "", "VIP interface of a new LB server")
	noFailover := fs.Bool("nofailover-until-synced", false, "keep a new replica out of failover until it has caught up")
	maxLag := fs.Int64("max-lag-bytes", 0, "lag at which a new replica counts as caught up (default 16 MiB)")
	wipe := fs.Bool("wipe", false, "remove: also remove PostgreSQL data on the node")
	reason := fs.String("reason", "", "why (required, goes to the audit log)")
	dry := fs.Bool("dry-run", false, "show the plan and the validation report only")
	sshKey := fs.String("ssh-key", "", "add/replace: bootstrap the new machine over SSH first (Standards, pre-flight, certificates, agent)")
	sshUser := fs.String("ssh-user", "root", "SSH user for -ssh-key")
	caDir := fs.String("ca", defaultCA(), "internal CA directory for -ssh-key (default: the controller's on this machine, else ./ca)")
	fs.Parse(args[1:])
	if *cluster == "" {
		return errors.New("-cluster is required")
	}
	if sub == "list" {
		return nodeList(api, *cluster)
	}
	if *name == "" {
		return errors.New("-name is required")
	}
	if *reason == "" && !*dry {
		return errors.New("-reason is required")
	}
	q := url.Values{}
	if *dry {
		q.Set("dry_run", "1")
	}
	var method, path string
	var body any
	switch sub {
	case "add":
		if *ip == "" {
			return errors.New("-ip is required")
		}
		sv := spec.Server{Name: *name, IP: *ip, Interface: *iface, RAMMB: *ram, CPUs: *cpus}
		for _, r := range strings.Split(*roles, ",") {
			if r = strings.TrimSpace(r); r != "" {
				sv.Roles = append(sv.Roles, spec.Role(r))
			}
		}
		method, path = http.MethodPost, clusterPath(*cluster, "/nodes")
		body = controller.AddNodeRequest{Server: sv, NoFailoverUntilSynced: *noFailover, MaxLagBytes: *maxLag}
		if *sshKey != "" && !*dry {
			if err := bootstrapNew(api, *cluster, sv, *sshKey, *sshUser, *caDir); err != nil {
				return err
			}
		}
	case "remove":
		if *wipe {
			q.Set("wipe", "1")
		}
		method, path = http.MethodDelete, clusterPath(*cluster, "/nodes/"+url.PathEscape(*name))
	case "replace":
		method, path = http.MethodPost, clusterPath(*cluster, "/nodes/"+url.PathEscape(*name)+"/replace")
		body = controller.ReplaceNodeRequest{IP: *ip, MaxLagBytes: *maxLag}
		if *sshKey != "" && !*dry {
			sv, err := currentServer(api, *cluster, *name)
			if err != nil {
				return err
			}
			if *ip != "" {
				sv.IP = *ip
			}
			if err := bootstrapNew(api, *cluster, sv, *sshKey, *sshUser, *caDir, "-new-host-key"); err != nil {
				return err
			}
		}
	default:
		return fmt.Errorf("unknown node command %q", sub)
	}
	return membershipCall(api, method, path, q, *reason, body, *dry)
}

// cmdEtcd sets the etcd members (3 or 5), one member at a time, adding before removing:
//
//	pgforge etcd set -cluster main -members pg-node1,pg-node2,pg-node3,pg-node4,pg-node5 -reason "..."
func cmdEtcd(args []string) error {
	if len(args) == 0 || args[0] != "set" {
		return errors.New("usage: pgforge etcd set -cluster NAME -members a,b,c -reason TEXT [-dry-run]")
	}
	fs := flag.NewFlagSet("etcd set", flag.ExitOnError)
	api := newAPIFlags(fs)
	cluster := fs.String("cluster", "", "cluster name")
	members := fs.String("members", "", "servers that should be etcd members afterwards, comma separated")
	reason := fs.String("reason", "", "why (required)")
	dry := fs.Bool("dry-run", false, "show the plan and the validation report only")
	fs.Parse(args[1:])
	if *cluster == "" || *members == "" || (*reason == "" && !*dry) {
		return errors.New("-cluster, -members and -reason are required")
	}
	var list []string
	for _, m := range strings.Split(*members, ",") {
		if m = strings.TrimSpace(m); m != "" {
			list = append(list, m)
		}
	}
	q := url.Values{}
	if *dry {
		q.Set("dry_run", "1")
	}
	return membershipCall(api, http.MethodPut, clusterPath(*cluster, "/etcd"), q, *reason, controller.EtcdMembersRequest{Members: list}, *dry)
}

func membershipCall(api *apiClient, method, path string, q url.Values, reason string, body any, dry bool) error {
	if len(q) > 0 {
		path += "?" + q.Encode()
	}
	hdr := map[string]string{}
	if reason != "" {
		hdr["X-PGForge-Reason"] = reason
	}
	if dry {
		var plan controller.MembershipPlan
		if err := api.call(method, path, hdr, body, &plan); err != nil {
			return err
		}
		for i, s := range plan.Steps {
			fmt.Printf("%2d. %s\n", i+1, s)
		}
		for _, f := range plan.Report.Findings {
			fmt.Println("   ", f)
		}
		return nil
	}
	var started jobStarted
	if err := api.call(method, path, hdr, body, &started); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "version %d stored (job %s)\n", started.Version, started.Job)
	return api.follow(started.Job)
}

func nodeList(api *apiClient, cluster string) error {
	var out struct {
		Servers      []controller.NodeView `json:"servers"`
		PatroniError string                `json:"patroni_error"`
		EtcdError    string                `json:"etcd_error"`
	}
	if err := api.call(http.MethodGet, clusterPath(cluster, "/nodes"), nil, nil, &out); err != nil {
		return err
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "NAME\tIP\tROLES\tAGENT\tPATRONI\tETCD")
	for _, v := range out.Servers {
		var roles []string
		for _, r := range v.Roles {
			roles = append(roles, string(r))
		}
		agent := v.Agent
		if agent == "" {
			agent = "down"
		}
		pg, et := "-", "-"
		if v.Patroni != nil {
			pg = v.Patroni.Role + "/" + v.Patroni.State
		}
		if v.Etcd != nil {
			et = "member"
			if v.Etcd.IsLearner {
				et = "learner"
			}
			if !v.EtcdOK {
				et += " (unhealthy)"
			}
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n", v.Name, v.IP, strings.Join(roles, ","), agent, pg, et)
	}
	tw.Flush()
	for _, e := range []string{out.PatroniError, out.EtcdError} {
		if e != "" {
			fmt.Fprintln(os.Stderr, "warning:", e)
		}
	}
	return nil
}

func storedSpec(api *apiClient, cluster string) (*spec.Cluster, error) {
	var b []byte
	if err := api.call(http.MethodGet, clusterPath(cluster, "/export"), nil, nil, &b); err != nil {
		return nil, err
	}
	var c spec.Cluster
	if err := yaml.Unmarshal(b, &c); err != nil {
		return nil, err
	}
	c.ApplyDefaults()
	return &c, nil
}

func currentServer(api *apiClient, cluster, name string) (spec.Server, error) {
	c, err := storedSpec(api, cluster)
	if err != nil {
		return spec.Server{}, err
	}
	sv, ok := c.Server(name)
	if !ok {
		return spec.Server{}, fmt.Errorf("no server %q in %s", name, cluster)
	}
	return sv, nil
}

// bootstrapNew runs the bootstrap command for the new machine against the
// stored spec with the server in place: Standards, pre-flight checks,
// certificates and the agent.
func bootstrapNew(api *apiClient, cluster string, sv spec.Server, key, user, caDir string, more ...string) error {
	c, err := storedSpec(api, cluster)
	if err != nil {
		return err
	}
	replaced := false
	for i := range c.Servers {
		if c.Servers[i].Name == sv.Name {
			c.Servers[i], replaced = sv, true
		}
	}
	if !replaced {
		c.Servers = append(c.Servers, sv)
	}
	b, err := yaml.Marshal(c)
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "pgforge-node-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	f := filepath.Join(dir, "cluster.yaml")
	if err := os.WriteFile(f, b, 0o600); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "==> bootstrapping %s before it joins\n", sv.Name)
	return cmdBootstrap(append([]string{"-f", f, "-server", sv.Name, "-ssh-key", key, "-ssh-user", user, "-ca", caDir}, more...))
}
