package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/adopt"
	"github.com/nos486/pgforge/internal/sshx"
	"github.com/nos486/pgforge/internal/store"
)

// cmdAdopt rebuilds a cluster's desired state and secrets on a new controller
// from its nodes, when no controller backup is left (plan §11.15).
func cmdAdopt(args []string) error {
	fs := flag.NewFlagSet("adopt", flag.ExitOnError)
	hosts := fs.String("hosts", "", "comma-separated seed nodes (IP or host[:port]); one is enough, the rest come from the spec")
	user := fs.String("ssh-user", "root", "SSH user (non-root users need passwordless sudo)")
	key := fs.String("ssh-key", "", "SSH private key")
	port := fs.Int("ssh-port", 22, "SSH port")
	data := fs.String("data", "/app/pgforge/data", "controller state directory")
	cluster := fs.String("cluster", "", "cluster to adopt when the nodes hold several")
	from := fs.String("from", "", "take the desired state from this node instead of the newest version")
	reason := fs.String("reason", "", "reason recorded with the adopted version (required unless -dry-run)")
	dry := fs.Bool("dry-run", false, "only report; store nothing")
	out := fs.String("o", "", "also write the adopted spec to this file")
	asJSON := fs.Bool("json", false, "print the report as JSON")
	allowMissing := fs.Bool("allow-missing", false, "store the cluster even when some secrets were not recovered")
	unseal := fs.String("unseal-passphrase-file", "", "file with the passphrase of a sealed master key")
	fs.Parse(args)
	defer keepOwner(*data)()

	if *hosts == "" || *key == "" {
		return errors.New("usage: pgforge adopt -hosts IP[,IP...] -ssh-key KEY [-ssh-user U] [-data DIR] -reason TEXT [-dry-run]")
	}
	if !*dry && strings.TrimSpace(*reason) == "" {
		return errors.New("-reason is required (or use -dry-run)")
	}
	signer, err := sshx.LoadKey(*key)
	if err != nil {
		return err
	}
	// Host keys are pinned like bootstrap does, in the CA directory.
	pinFile := filepath.Join(*data, "ca", "hostkeys.json")
	pins := map[string]string{}
	if b, err := os.ReadFile(pinFile); err == nil {
		_ = json.Unmarshal(b, &pins)
	}
	var mu sync.Mutex
	recorded := map[string]string{}
	dial := func(ctx context.Context, _, host string) (adopt.Remote, error) {
		ip, _, err := net.SplitHostPort(host)
		addr := host
		if err != nil {
			ip, addr = host, net.JoinHostPort(host, strconv.Itoa(*port))
		}
		mu.Lock()
		pin := pins[ip]
		mu.Unlock()
		cl, err := sshx.Dial(ctx, sshx.Config{Addr: addr, User: *user, Signer: signer, HostKey: pin})
		if err != nil {
			return nil, err
		}
		if pin == "" {
			mu.Lock()
			pins[ip], recorded[ip] = cl.HostKey, cl.HostKey
			mu.Unlock()
		}
		return adopt.SSH{R: cl}, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	rep, err := adopt.Run(ctx, adopt.Options{Seeds: split(*hosts), Dial: dial, Cluster: *cluster, From: *from})
	if err != nil {
		return err
	}

	// The CA: agents only trust the CA that issued their certificates.
	caNote := caStatus(ctx, *data, rep, dial)
	if caNote != "" {
		rep.Warnings = append(rep.Warnings, caNote)
	}

	if *out != "" {
		if err := os.WriteFile(*out, []byte(rep.SpecText), 0o600); err != nil {
			return err
		}
	}
	if *asJSON {
		if err := json.NewEncoder(os.Stdout).Encode(rep); err != nil {
			return err
		}
	} else {
		printAdopt(rep)
	}
	if *dry {
		fmt.Fprintln(os.Stderr, "dry run: nothing stored")
		return nil
	}

	if len(rep.Missing) > 0 && !*allowMissing {
		return fmt.Errorf("secrets %s were not recovered; make their nodes reachable and run adopt again, or use -allow-missing", strings.Join(rep.Missing, ", "))
	}
	if _, err := os.Stat(*data); err != nil {
		return fmt.Errorf("%s: %w", *data, err)
	}
	st, err := openStoreHere(*data, *unseal)
	if err != nil {
		return err
	}
	defer st.Close()
	if _, err := st.GetCluster(ctx, rep.Cluster); err == nil {
		return fmt.Errorf("cluster %q already exists in this controller; adopt only into a controller that does not know it", rep.Cluster)
	} else if !errors.Is(err, store.ErrNotFound) {
		return err
	}
	v, err := st.PutCluster(ctx, rep.Cluster, rep.SpecText, 0, "adopt", fmt.Sprintf("%s (adopted from nodes: version %d of %s, from %s)", *reason, rep.Version, rep.UpdatedAt, strings.Join(rep.Source, ", ")))
	if err != nil {
		return err
	}
	for _, n := range rep.Recovered {
		if err := st.PutSecret(ctx, rep.Cluster, n, rep.Secrets[n]); err != nil {
			return err
		}
	}
	drifted := 0
	for _, n := range rep.Nodes {
		drifted += len(n.Drifted)
	}
	if err := st.Audit(ctx, "adopt", "cluster.adopt", rep.Cluster, fmt.Sprintf("version=%d source_version=%d secrets=%d missing=%d drifted_files=%d dcs_drift=%d reason=%s",
		v, rep.Version, len(rep.Recovered), len(rep.Missing), drifted, len(rep.DCS), *reason)); err != nil {
		return err
	}
	if len(recorded) > 0 {
		if b, err := json.MarshalIndent(pins, "", "  "); err == nil {
			_ = os.MkdirAll(filepath.Dir(pinFile), 0o700)
			_ = os.WriteFile(pinFile, b, 0o600)
		}
	}
	fmt.Printf("stored cluster %s as version %d with %d secrets. Start the controller and review the Drift page before any apply.\n", rep.Cluster, v, len(rep.Recovered))
	return nil
}

// caStatus compares the controller's CA with the one the agents trust.
func caStatus(ctx context.Context, data string, rep *adopt.Report, dial adopt.Dialer) string {
	local, lerr := os.ReadFile(filepath.Join(data, "ca", "ca.crt"))
	for _, n := range rep.Nodes {
		if n.Error != "" {
			continue
		}
		r, err := dial(ctx, n.Name, n.IP)
		if err != nil {
			continue
		}
		remote, err := r.ReadFile(ctx, "/app/pgforge-agent/config/certs/ca.crt")
		r.Close()
		if err != nil {
			continue
		}
		switch {
		case lerr != nil:
			return "this controller has no CA yet: the agents trust the old CA, whose key was lost with the old controller; reissue the node certificates (pgforge bootstrap) before the controller can reach the agents"
		case !bytes.Equal(bytes.TrimSpace(local), bytes.TrimSpace(remote)):
			return "the agents trust a different CA than this controller: reissue the node certificates (pgforge bootstrap) before the controller can reach the agents"
		}
		return ""
	}
	return ""
}

func printAdopt(r *adopt.Report) {
	fmt.Printf("cluster %s: desired state version %d (%s) from %s\n", r.Cluster, r.Version, r.UpdatedAt, strings.Join(r.Source, ", "))
	for _, n := range r.Nodes {
		switch {
		case n.Error != "":
			fmt.Printf("  %-14s %-15s unreachable: %s\n", n.Name, n.IP, n.Error)
		case len(n.Drifted) == 0:
			fmt.Printf("  %-14s %-15s %d files match (state v%d)\n", n.Name, n.IP, n.Files, n.Version)
		default:
			fmt.Printf("  %-14s %-15s %d files, %d differ (state v%d):\n", n.Name, n.IP, n.Files, len(n.Drifted), n.Version)
			for _, d := range n.Drifted {
				fmt.Printf("      %s\n", d)
			}
		}
	}
	fmt.Printf("secrets recovered: %d (%s)\n", len(r.Recovered), strings.Join(r.Recovered, ", "))
	if len(r.Missing) > 0 {
		fmt.Printf("secrets NOT recovered: %s (their files were unreachable or differ; a newly generated value would not match what the services hold, so do not apply before they are recovered)\n", strings.Join(r.Missing, ", "))
	}
	for _, c := range r.Conflicts {
		fmt.Println("conflict:", c)
	}
	switch {
	case r.DCSError != "":
		fmt.Println("DCS: not read:", r.DCSError)
	case len(r.DCS) == 0:
		fmt.Println("DCS: postgresql.parameters match the desired state")
	default:
		fmt.Printf("DCS: %d parameters differ from the desired state (adopt or revert them on the Drift page):\n", len(r.DCS))
		for _, d := range r.DCS {
			fmt.Printf("  %s: desired %q, live %q\n", d.Name, d.Desired, d.Live)
		}
	}
	for _, f := range r.Findings {
		fmt.Println("spec:", f)
	}
	for _, w := range r.Warnings {
		fmt.Println("warning:", w)
	}
}
