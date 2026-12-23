package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"time"

	"github.com/nos486/pgforge"
	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/bootstrap"
	"github.com/nos486/pgforge/internal/ca"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/pki"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/sshx"
)

// hostPackages is where the offline installation keeps the packages; empty
// on other machines.
func hostPackages() string {
	dir := filepath.Join(filepath.Dir(controllerData), "packages")
	if _, err := os.Stat(dir); err != nil {
		return ""
	}
	return dir
}

// controllerCA is the CA of the controller on this machine, "" when there is
// none. Agents trust only that CA.
func controllerCA() string {
	dir := filepath.Join(controllerData, "ca")
	if _, err := os.Stat(filepath.Join(dir, "ca.crt")); err != nil {
		return ""
	}
	return dir
}

// defaultCA is the CA directory a command uses when -ca is not given: the
// controller's own when this machine has one, else ./ca.
func defaultCA() string {
	if dir := controllerCA(); dir != "" {
		return dir
	}
	return "ca"
}

// loadOrCreateCA loads the CA of dir. A new one is made only where no
// controller's CA exists on this machine: certificates of a second CA would
// be refused by the controller, and the new server could not be managed.
func loadOrCreateCA(dir string) (*ca.CA, error) {
	root, err := ca.Load(dir)
	if err == nil {
		return root, nil
	}
	if own := controllerCA(); own != "" {
		return nil, fmt.Errorf("no CA in %q (%v). The controller on this machine keeps its CA in %s: run the command with -ca %s, or leave -ca out. A new CA is not created, because the controller would not trust its certificates", dir, err, own, own)
	}
	if root, err = ca.New("PGForge Internal CA"); err != nil {
		return nil, err
	}
	if err := root.Save(dir); err != nil {
		return nil, err
	}
	fmt.Fprintln(os.Stderr, "created a new internal CA in", dir, "- keep this directory: every later command for this cluster needs it")
	return root, nil
}

// cmdBootstrap prepares servers over SSH: doctor, Standards step, certificates,
// agent (plan §5, §5c, §1b.3). Host key fingerprints are pinned by
// address in <ca-dir>/hostkeys.json on first contact.
func cmdBootstrap(args []string) error {
	fs := flag.NewFlagSet("bootstrap", flag.ExitOnError)
	f := fs.String("f", "", "cluster spec")
	only := fs.String("server", "", "bootstrap only this server (default: all)")
	user := fs.String("ssh-user", "root", "SSH user (non-root users need passwordless sudo)")
	key := fs.String("ssh-key", "", "SSH private key")
	port := fs.Int("ssh-port", 22, "SSH port")
	caDir := fs.String("ca", defaultCA(), "internal CA directory (default: the controller's on this machine, else ./ca, created if this machine has no controller)")
	force := fs.Bool("force", false, "continue past failed required prerequisites")
	pull := fs.Bool("pull", true, "pull the agent image from the registry")
	skipStd := fs.Bool("skip-standards", false, "do not touch host settings")
	newHost := fs.Bool("new-host-key", false, "the server is a new or reinstalled machine: record its SSH host key again")
	packages := fs.String("packages", hostPackages(), "directory with the bundle's packages for Docker and the base tools; missing ones are installed from it")
	asJSON := fs.Bool("json", false, "print results as JSON")
	fs.Parse(args)
	defer keepOwner(*caDir)()

	c, err := loadSpec(*f)
	if err != nil {
		return err
	}
	if fs := c.Validate(); spec.Blocked(fs) {
		return errors.New("spec has blockers; run pgforge validate")
	}
	if *key == "" {
		return errors.New("-ssh-key is required")
	}
	signer, err := sshx.LoadKey(*key)
	if err != nil {
		return err
	}
	root, err := loadOrCreateCA(*caDir)
	if err != nil {
		return err
	}
	cf, err := compat.Parse(pgforge.CompatYAML)
	if err != nil {
		return err
	}
	ctl, err := pki.Controller(root)
	if err != nil {
		return err
	}
	ctlCert, err := tls.X509KeyPair(ctl.CertPEM, ctl.KeyPEM)
	if err != nil {
		return err
	}
	pins := map[string]string{}
	pinFile := filepath.Join(*caDir, "hostkeys.json")
	if b, err := os.ReadFile(pinFile); err == nil {
		_ = json.Unmarshal(b, &pins)
	}

	ctx := context.Background()
	var results []*bootstrap.Result
	var failed []string
	for _, s := range c.Servers {
		if *only != "" && s.Name != *only {
			continue
		}
		fmt.Fprintf(os.Stderr, "==> %s (%s)\n", s.Name, s.IP)
		if *newHost {
			delete(pins, s.IP)
		}
		cl, err := sshx.Dial(ctx, sshx.Config{Addr: net.JoinHostPort(s.IP, strconv.Itoa(*port)), User: *user, Signer: signer, HostKey: pins[s.IP]})
		if err != nil {
			fmt.Fprintf(os.Stderr, "    ssh: %v\n", err)
			failed = append(failed, s.Name)
			continue
		}
		if pins[s.IP] == "" {
			pins[s.IP] = cl.HostKey
			fmt.Fprintf(os.Stderr, "    recorded host key %s\n", cl.HostKey)
		}
		res, err := bootstrap.Run(ctx, bootstrap.Options{
			Cluster: c, Server: s, CA: root, Compat: cf, Remote: cl,
			Force: *force, PullImage: *pull, SkipStandards: *skipStd, Packages: *packages,
			SaveImage: func(ctx context.Context, ref string) ([]byte, error) {
				return exec.CommandContext(ctx, "docker", "save", ref).Output()
			},
			Probe: func(ctx context.Context, s spec.Server) (string, error) {
				ac := agent.NewClient(fmt.Sprintf("https://%s:%d", s.IP, c.Network.Ports.Agent), ctlCert, root.Pool())
				fc, err := ac.Facts(ctx)
				if err != nil {
					return "", err
				}
				return fmt.Sprintf("agent %s on %s %s", fc.AgentVer, fc.OSID, fc.OSVersion), nil
			},
			Progress: func(st bootstrap.Step) {
				fmt.Fprintf(os.Stderr, "    %-14s %-7s %s (%s)\n", st.Name, st.Status, st.Detail, st.Duration)
			},
		})
		cl.Close()
		results = append(results, res)
		if err != nil {
			failed = append(failed, s.Name)
			if errors.Is(err, bootstrap.ErrNotReady) && res != nil {
				for _, ch := range res.Report.Checks {
					if ch.Required && ch.Status == "fail" {
						fmt.Fprintf(os.Stderr, "      FAIL %s: %s\n", ch.Title, ch.Detail)
					}
				}
			}
		}
	}
	if b, err := json.MarshalIndent(pins, "", "  "); err == nil {
		_ = os.WriteFile(pinFile, b, 0o600)
	}
	if *asJSON {
		_ = json.NewEncoder(os.Stdout).Encode(results)
	}
	if len(failed) > 0 {
		return fmt.Errorf("bootstrap failed on: %v", failed)
	}
	fmt.Fprintf(os.Stderr, "bootstrap finished at %s\n", time.Now().Format(time.Kitchen))
	return nil
}
