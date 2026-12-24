// Package bootstrap prepares a server over SSH so the controller can manage it
// through the agent afterwards (plan §1b.3, §5, §5c): run the Prerequisites
// Doctor, apply the Standards step, install certificates, start the agent and
// verify it answers over mTLS. Every step is idempotent, so a failed bootstrap
// is simply run again.
package bootstrap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nos486/pgfort/internal/ca"
	"github.com/nos486/pgfort/internal/compat"
	"github.com/nos486/pgfort/internal/doctor"
	"github.com/nos486/pgfort/internal/pki"
	"github.com/nos486/pgfort/internal/render"
	"github.com/nos486/pgfort/internal/spec"
	"github.com/nos486/pgfort/internal/sshx"
	"github.com/nos486/pgfort/internal/standards"
)

// StepStatus of one bootstrap step.
type StepStatus string

const (
	Done    StepStatus = "done"
	Failed  StepStatus = "failed"
	Skipped StepStatus = "skipped"
	Started StepStatus = "started" // reported only to Progress
)

// Step is reported as the bootstrap progresses.
type Step struct {
	Name     string        `json:"name"`
	Status   StepStatus    `json:"status"`
	Detail   string        `json:"detail,omitempty"`
	Duration time.Duration `json:"duration"`
}

// AgentProbe verifies the agent answers over mTLS (agent.Client.Facts in production).
type AgentProbe func(ctx context.Context, s spec.Server) (string, error)

// Options for one server.
type Options struct {
	Cluster *spec.Cluster
	Server  spec.Server
	CA      *ca.CA
	Compat  *compat.File
	Remote  sshx.Remote
	// Force continues past failed required doctor checks (recorded in audit).
	Force bool
	// AllowSmall accepts a server below the CPU and RAM its roles need (tests).
	AllowSmall bool
	// Packages is the bundle's packages directory. When set, missing packages
	// are installed from it.
	Packages string
	// SkipStandards leaves host settings alone (re-bootstrap of the agent only).
	SkipStandards bool
	// PullImage pulls the agent image from the registry; when false the image
	// must already be loaded (docker load from the bundle).
	PullImage bool
	// SaveImage exports the agent image from this machine ("docker save");
	// nil or an error falls back to pulling. A server that is new to a
	// running cluster cannot pull yet: the controller's firewall and registry
	// only know it after the change that adds it is applied.
	SaveImage func(ctx context.Context, ref string) ([]byte, error)
	Probe     AgentProbe
	// Progress is called after each step.
	Progress func(Step)
	// Now is the controller clock for the skew check.
	Now func() time.Time
}

// Result of a bootstrap.
type Result struct {
	Server string        `json:"server"`
	Report doctor.Report `json:"report"`
	Kernel any           `json:"kernel,omitempty"`
	Steps  []Step        `json:"steps"`
	OK     bool          `json:"ok"`
}

// fixedByStandards are the doctor checks the Standards step repairs by
// itself: it points chrony at the controller, and loads the kernel modules
// and the watchdog (it fails if they cannot be loaded).
var fixedByStandards = map[string]bool{"time.skew": true, "kernel.modules": true, "kernel.watchdog": true}

// FixedByStandards reports whether the Standards step repairs a failed doctor
// check by itself, so it does not hold a bootstrap back.
// On servers in use it leaves the time service alone.
func FixedByStandards(id string, inUse bool) bool {
	return fixedByStandards[id] && !(inUse && id == "time.skew")
}

// ErrNotReady is returned when required prerequisites fail and Force is off.
var ErrNotReady = errors.New("bootstrap: server is not ready; fix the failed prerequisites or rerun with force")

// Run bootstraps one server.
func Run(ctx context.Context, o Options) (*Result, error) {
	if o.Now == nil {
		o.Now = time.Now
	}
	res := &Result{Server: o.Server.Name}
	step := func(name string, f func() (string, error)) error {
		start := time.Now()
		detail, err := f()
		st := Step{Name: name, Status: Done, Detail: detail, Duration: time.Since(start).Round(time.Millisecond)}
		if err != nil {
			st.Status, st.Detail = Failed, err.Error()
		}
		res.Steps = append(res.Steps, st)
		if o.Progress != nil {
			o.Progress(st)
		}
		return err
	}
	c, s, r := o.Cluster, o.Server, o.Remote

	// 1. Prerequisites Doctor over SSH.
	examine := func() {
		res.Report = doctor.Run(ctx, sshx.Host{R: r, Ctx: ctx}, doctor.Options{
			Roles: s.Roles, Compat: o.Compat, PGMaj: c.PGMajor, Ports: c.PortsOn(s),
			Clock: o.Now, Production: c.Profile == spec.ProfileProduction,
			Firewall: c.FirewallOn(s), InUse: c.ServersInUse, NoWatchdog: c.Replication.Watchdog == "off",
		})
	}
	examine()
	if repo := Repo(o.Packages, res.Report.OS); repo != "" {
		var pkgs []string
		for _, ch := range res.Report.Checks {
			pkgs = append(pkgs, Installable(ch)...)
		}
		if len(pkgs) > 0 {
			if o.Progress != nil {
				o.Progress(Step{Name: "packages", Status: Started, Detail: "installing " + strings.Join(pkgs, ", ")})
			}
			if err := step("packages", func() (string, error) {
				return "installed " + strings.Join(pkgs, ", "), installPackages(ctx, r, repo, res.Report.OS.Family, pkgs)
			}); err != nil {
				return res, err
			}
			examine()
		}
	}
	if err := step("prerequisites", func() (string, error) {
		var failed []string
		for _, ch := range res.Report.Checks {
			if !o.SkipStandards && FixedByStandards(ch.ID, c.ServersInUse) || o.AllowSmall && ch.ID == doctor.SizeCheck {
				continue
			}
			if ch.Required && ch.Status == doctor.Fail {
				failed = append(failed, ch.ID)
			}
		}
		if len(failed) == 0 {
			return "all required checks passed", nil
		}
		msg := "failed: " + strings.Join(failed, ", ")
		if o.Force {
			return msg + " (forced)", nil
		}
		return "", fmt.Errorf("%w (%s)", ErrNotReady, msg)
	}); err != nil {
		return res, err
	}
	rhel := res.Report.OS.Family == "rpm"
	selinux := false
	for _, ch := range res.Report.Checks {
		if ch.ID == "sec.selinux" && strings.HasPrefix(ch.Detail, "enforcing") {
			selinux = true
		}
	}

	// 2. Standards step (§5.2).
	if o.SkipStandards {
		res.Steps = append(res.Steps, Step{Name: "standards", Status: Skipped})
	} else if err := step("standards", func() (string, error) {
		h := standards.Host{Server: s, RHEL: rhel, SELinux: selinux, CAPEM: o.CA.PEM}
		if out, err := r.Run(ctx, standards.DockerProbe, nil); err == nil {
			h.Docker = standards.ParseDockerStorage(out)
		}
		files, k, err := standards.Files(c, h)
		if err != nil {
			return "", err
		}
		res.Kernel = k
		for _, f := range files {
			if err := sshx.Upload(ctx, r, f.Path, f.Content, f.Mode, f.UID, f.GID); err != nil {
				return "", fmt.Errorf("%s: %w", f.Path, err)
			}
		}
		script := standards.ApplyScript(c, h)
		if err := sshx.Upload(ctx, r, "/app/pgfort-agent/data/standards.sh", []byte(script), 0o700, 0, 0); err != nil {
			return "", err
		}
		if _, err := r.Run(ctx, "sh /app/pgfort-agent/data/standards.sh", nil); err != nil {
			return "", err
		}
		return fmt.Sprintf("%d files, hugepages=%d, overcommit_memory=%d", len(files), k.NrHugepages, k.OvercommitMemory), nil
	}); err != nil {
		return res, err
	}

	// 3. Certificates (§14).
	if err := step("certificates", func() (string, error) {
		files, err := pki.Server(o.CA, c, s)
		if err != nil {
			return "", err
		}
		if s.Has(spec.RoleController) {
			// The server may monitor clusters whose servers do not accept the
			// new kind of scrape certificate yet.
			if old, err := (sshx.Host{R: r, Ctx: ctx}).ReadFile(pki.ScrapeCertPath); err == nil && pki.IsOldScrape(old) {
				if files, err = pki.KeepOldScrape(o.CA, files); err != nil {
					return "", err
				}
			}
		}
		for _, f := range files {
			if err := sshx.Upload(ctx, r, f.Path, f.Content, f.Mode, f.UID, f.GID); err != nil {
				return "", fmt.Errorf("%s: %w", f.Path, err)
			}
		}
		return fmt.Sprintf("%d files", len(files)), nil
	}); err != nil {
		return res, err
	}

	// 4. Agent.
	if err := step("agent", func() (string, error) {
		files, err := render.Server(c, s)
		if err != nil {
			return "", err
		}
		for _, f := range files {
			if f.Path == "/app/pgfort-agent/docker-compose.yml" {
				if err := sshx.Upload(ctx, r, f.Path, f.Content, f.Mode, f.UID, f.GID); err != nil {
					return "", err
				}
			}
			// firewalld's zones block the agent's port, and the agent cannot
			// open it before the controller reaches it: load the policy here
			// once. Later versions come from Apply.
			if f.Path == render.FirewalldPath {
				if _, err := r.Run(ctx, firewalldFirstPolicy, f.Content); err != nil {
					return "", fmt.Errorf("firewalld policy: %w", err)
				}
			}
		}
		cmd, from := "cd /app/pgfort-agent && ", ""
		if o.PullImage && o.sendImage(ctx, r, c.Images.Registry+"/"+c.Images.Agent) {
			from = " (image sent over SSH)"
		} else if o.PullImage {
			cmd += "docker compose pull --quiet && "
		}
		cmd += "docker compose up -d --remove-orphans"
		if _, err := r.Run(ctx, cmd, nil); err != nil {
			return "", err
		}
		return "pgfort-agent started" + from, nil
	}); err != nil {
		return res, err
	}

	// 4b. SELinux pre-flight (§5b.3): a confined container can use /app.
	if rhel && selinux && !o.SkipStandards {
		if err := step("selinux-probe", func() (string, error) {
			out, err := r.Run(ctx, "sh -s", []byte(standards.SELinuxProbe(c, s, c.Images.Registry+"/"+c.Images.Agent)))
			if err != nil {
				return "", fmt.Errorf("SELinux denies a container on /app (never disable SELinux; check the labels and the pgfort module): %s", strings.TrimSpace(out))
			}
			return strings.TrimSpace(out), nil
		}); err != nil {
			return res, err
		}
	}

	// 5. Verify mTLS reachability from the controller.
	if o.Probe != nil {
		if err := step("agent-verify", func() (string, error) {
			var last error
			for i := 0; i < 10; i++ {
				v, err := o.Probe(ctx, s)
				if err == nil {
					return v, nil
				}
				last = err
				select {
				case <-ctx.Done():
					return "", ctx.Err()
				case <-time.After(time.Duration(i+1) * 500 * time.Millisecond):
				}
			}
			if c.FirewallOn(s) == spec.FirewallNone {
				return "", fmt.Errorf("agent not reachable over mTLS: %w. PgFort does not change the firewall of this server; let the controller reach TCP port %d there", last, c.Network.Ports.Agent)
			}
			return "", fmt.Errorf("agent not reachable over mTLS: %w", last)
		}); err != nil {
			return res, err
		}
	}
	res.OK = true
	return res, nil
}

// firewalldFirstPolicy installs the policy from stdin unless there is one.
// It names only PgFort's own ports, so SSH stays with the server's zones.
const firewalldFirstPolicy = `set -e
p=/etc/firewalld/policies/pgfort.xml
[ ! -e "$p" ] || { cat >/dev/null; exit 0; }
umask 022
cat > "$p"
! command -v restorecon >/dev/null || restorecon "$p"
firewall-cmd --reload >/dev/null || { rm -f "$p"; firewall-cmd --reload >/dev/null 2>&1; exit 1; }
`

// MarshalReport is a helper for storing the result.
func (r *Result) MarshalReport() string {
	b, _ := json.Marshal(r)
	return string(b)
}

// sendImage makes sure the server has the image, copying it over SSH from
// this machine. False means the server must pull it.
func (o Options) sendImage(ctx context.Context, r sshx.Remote, ref string) bool {
	if o.SaveImage == nil {
		return false
	}
	b, err := o.SaveImage(ctx, ref)
	if err != nil || len(b) == 0 {
		return false
	}
	_, err = r.Run(ctx, "docker load --quiet", b)
	return err == nil
}
