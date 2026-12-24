package bootstrap

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/nos486/pgfort/internal/ca"
	"github.com/nos486/pgfort/internal/compat"
	"github.com/nos486/pgfort/internal/pki"
	"github.com/nos486/pgfort/internal/spec"
)

// fakeRemote answers reads for a few files and records uploads and commands.
type fakeRemote struct {
	mu      sync.Mutex
	files   map[string]string
	uploads map[string]string
	cmds    []string
	probes  []string // SELinux pre-flight scripts
	avc     string   // when set, the pre-flight reports these denials
}

func (f *fakeRemote) Run(_ context.Context, cmd string, stdin []byte) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cmds = append(f.cmds, cmd)
	switch {
	case strings.HasPrefix(cmd, "cat -- "):
		p := strings.Trim(strings.TrimPrefix(cmd, "cat -- "), "'")
		if s, ok := f.files[p]; ok {
			return s, nil
		}
		return "", errors.New("missing")
	case strings.Contains(cmd, "&& cat > "):
		// sshx.Upload: "mkdir -p 'dir' && umask 077 && cat > 'tmp' ... mv -f 'tmp' 'path'"
		path := cmd[strings.LastIndex(cmd, " '")+2 : len(cmd)-1]
		f.uploads[path] = string(stdin)
		return "", nil
	case strings.HasPrefix(cmd, "sh /app/pgfort-agent/data/standards.sh"), strings.HasPrefix(cmd, "cd /app/pgfort-agent"):
		return "", nil
	case cmd == firewalldFirstPolicy:
		f.uploads["/etc/firewalld/policies/pgfort.xml"] = string(stdin)
		return "", nil
	case cmd == "sh -s":
		f.probes = append(f.probes, string(stdin))
		if f.avc != "" {
			return f.avc, errors.New("exit 1")
		}
		return "no SELinux denials for containers\n", nil
	}
	return "", errors.New("not available in fake")
}
func (f *fakeRemote) Close() error { return nil }

func setup(t *testing.T) (Options, *fakeRemote) {
	root, _ := ca.New("t")
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cf, _ := compat.Load("../../compat.yaml")
	s, _ := c.Server("pg-node1")
	fr := &fakeRemote{files: map[string]string{
		"/etc/os-release":            "ID=\"rhel\"\nVERSION_ID=\"9.4\"\nPRETTY_NAME=\"RHEL 9.4\"\n",
		"/etc/hostname":              "pg-node1\n",
		"/proc/sys/kernel/osrelease": "5.14.0-427.el9.x86_64",
		"/sys/fs/selinux/enforce":    "1",
	}, uploads: map[string]string{}}
	return Options{Cluster: c, Server: s, CA: root, Compat: cf, Remote: fr}, fr
}

func TestNotReadyStops(t *testing.T) {
	o, fr := setup(t)
	res, err := Run(context.Background(), o)
	if !errors.Is(err, ErrNotReady) || res.OK {
		t.Fatalf("expected not ready, got %v", err)
	}
	if len(fr.uploads) != 0 {
		t.Fatal("nothing may be written when prerequisites fail")
	}
}

func TestForcedBootstrap(t *testing.T) {
	o, fr := setup(t)
	o.Force = true
	probed := false
	o.Probe = func(context.Context, spec.Server) (string, error) { probed = true; return "agent 0.1.0", nil }
	var steps []string
	o.Progress = func(s Step) { steps = append(steps, s.Name+":"+string(s.Status)) }
	res, err := Run(context.Background(), o)
	if err != nil || !res.OK || !probed {
		t.Fatalf("bootstrap: %v %+v", err, res.Steps)
	}
	if got := strings.Join(steps, " "); got != "prerequisites:done standards:done certificates:done agent:done selinux-probe:done agent-verify:done" {
		t.Fatalf("steps %s", got)
	}
	for _, p := range []string{
		"/etc/sysctl.d/90-pgfort.conf", "/etc/docker/daemon.json", "/etc/docker/certs.d/registry.pgfort.local:5000/ca.crt",
		"/app/pgfort-agent/data/standards.sh", "/app/postgres/config/certs/server.key",
		"/app/pgfort-agent/config/certs/agent.crt", "/app/pgfort-agent/docker-compose.yml",
	} {
		if _, ok := fr.uploads[p]; !ok {
			t.Errorf("not uploaded: %s", p)
		}
	}
	if !strings.Contains(fr.uploads["/app/pgfort-agent/data/standards.sh"], "semanage fcontext") {
		t.Error("RHEL + SELinux enforcing must label /app")
	}
	if !strings.Contains(fr.uploads["/app/pgfort-agent/docker-compose.yml"], `"10.10.0.11:9443"`) {
		t.Error("agent must bind the node IP")
	}
}

func TestSELinuxProbeFailsBootstrap(t *testing.T) {
	o, fr := setup(t)
	o.Force = true
	fr.avc = "type=AVC msg=audit(1): avc:  denied  { write } scontext=system_u:system_r:container_t:s0:c1,c2 tcontext=unconfined_u:object_r:default_t:s0"
	res, err := Run(context.Background(), o)
	if err == nil || res.OK || !strings.Contains(err.Error(), "container_t") {
		t.Fatalf("denials must fail the bootstrap: %v", err)
	}
	if len(fr.probes) != 1 || !strings.Contains(fr.probes[0], "-v /app/postgres/data/pgdata:/probe/app/postgres/data/pgdata") ||
		strings.Contains(fr.probes[0], "/app/docker/data") || !strings.Contains(fr.probes[0], "registry.pgfort.local:5000/") {
		t.Fatalf("probe script:\n%v", fr.probes)
	}
}

func TestNoSELinuxProbeWhenPermissive(t *testing.T) {
	o, fr := setup(t)
	o.Force = true
	fr.files["/sys/fs/selinux/enforce"] = "0"
	if _, err := Run(context.Background(), o); err != nil {
		t.Fatal(err)
	}
	if len(fr.probes) != 0 {
		t.Fatal("the SELinux pre-flight runs only in enforcing mode")
	}
}

// firewalld blocks the agent's port until a policy opens it, so the first
// policy has to come with the bootstrap.
func TestFirewalldPolicyBeforeTheAgent(t *testing.T) {
	const policy = "/etc/firewalld/policies/pgfort.xml"
	o, fr := setup(t)
	o.Force = true
	if _, err := Run(context.Background(), o); err != nil || fr.uploads[policy] != "" {
		t.Fatalf("no policy for the nftables backend: %v", err)
	}
	o, fr = setup(t)
	o.Force = true
	o.Cluster.Network.Firewall = spec.FirewallFirewalld
	if _, err := Run(context.Background(), o); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(fr.uploads[policy], `port="9443"`) {
		t.Fatalf("the agent's port is not opened:\n%s", fr.uploads[policy])
	}
	var loaded bool
	for _, c := range fr.cmds {
		loaded = loaded || c == firewalldFirstPolicy
		if strings.HasSuffix(c, "docker compose up -d --remove-orphans") && !loaded {
			t.Fatal("the agent started before the policy was loaded")
		}
	}
}

// A controller server that monitors with the certificate of an older version
// keeps that kind: the other servers may not accept the new one yet.
func TestBootstrapKeepsTheOldScrapeCertificate(t *testing.T) {
	for _, old := range []bool{false, true} {
		o, fr := setup(t)
		o.Force = true
		o.Server, _ = o.Cluster.Server("controller")
		if old {
			l, err := pki.Controller(o.CA)
			if err != nil {
				t.Fatal(err)
			}
			fr.files[pki.ScrapeCertPath] = string(l.CertPEM)
		}
		if _, err := Run(context.Background(), o); err != nil {
			t.Fatal(err)
		}
		if got := fr.uploads[pki.ScrapeCertPath]; got == "" || pki.IsOldScrape([]byte(got)) != old {
			t.Fatalf("old %v: %q", old, got)
		}
	}
}
