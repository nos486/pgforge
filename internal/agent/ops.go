package agent

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"time"
)

// Executor runs a program without a shell. Tests replace it.
type Executor interface {
	Exec(ctx context.Context, name string, args ...string) (stdout string, err error)
	ExecInput(ctx context.Context, input []byte, name string, args ...string) (string, error)
}

// OSExec runs programs on the agent host.
type OSExec struct{}

func (OSExec) Exec(ctx context.Context, name string, args ...string) (string, error) {
	return OSExec{}.ExecInput(ctx, nil, name, args...)
}

func (OSExec) ExecInput(ctx context.Context, input []byte, name string, args ...string) (string, error) {
	var out, errb bytes.Buffer
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdout, cmd.Stderr = &out, &errb
	if input != nil {
		cmd.Stdin = bytes.NewReader(input)
	}
	if err := cmd.Run(); err != nil {
		return out.String(), fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, strings.TrimSpace(errb.String()))
	}
	return out.String(), nil
}

// Projects are the compose projects the agent may manage (allow-list, plan §14).
var Projects = map[string]bool{
	"postgres": true, "pgbouncer": true, "etcd": true, "haproxy": true,
	"keepalived": true, "pgbackrest": true, "exporters": true,
}

var imageRefRE = regexp.MustCompile(`^[a-z0-9][a-z0-9._/-]*(:[0-9]+)?(/[a-z0-9._-]+)*(:[A-Za-z0-9._-]+)?(@sha256:[a-f0-9]{64})?$`)

// Ops are the typed operations the controller can request.
type Ops struct {
	X Executor
	// NftTable is the only nftables table PGForge manages (never flush ruleset, §6.4).
	NftTable string
	// RulesPath is where the rendered ruleset lives.
	RulesPath string
	// BackupPath keeps the previous ruleset for rollback.
	BackupPath string

	mu       sync.Mutex
	rollback *time.Timer
}

// ComposeRequest starts or inspects a compose project under /app/<project>.
type ComposeRequest struct {
	Project string `json:"project"`
	Pull    bool   `json:"pull,omitempty"`
}

func composeArgs(project string, rest ...string) []string {
	dir := "/app/" + project
	return append([]string{"compose", "--project-directory", dir, "-f", dir + "/docker-compose.yml"}, rest...)
}

// ComposeUp runs "docker compose up -d" for an allow-listed project.
func (o *Ops) ComposeUp(ctx context.Context, r ComposeRequest) (string, error) {
	if !Projects[r.Project] {
		return "", fmt.Errorf("project %q is not managed by PGForge", r.Project)
	}
	if r.Pull {
		if _, err := o.X.Exec(ctx, "docker", composeArgs(r.Project, "pull", "--quiet")...); err != nil {
			return "", err
		}
	}
	return o.X.Exec(ctx, "docker", composeArgs(r.Project, "up", "-d", "--remove-orphans")...)
}

// ComposePS returns the JSON state of the project's containers.
func (o *Ops) ComposePS(ctx context.Context, project string) (string, error) {
	if !Projects[project] {
		return "", fmt.Errorf("project %q is not managed by PGForge", project)
	}
	return o.X.Exec(ctx, "docker", composeArgs(project, "ps", "--all", "--format", "json")...)
}

// PullRequest pre-pulls images before a rollout (plan §13b.4).
type PullRequest struct {
	Images []string `json:"images"`
}

// Pull pulls every image; a rollout must not start unless all succeed.
func (o *Ops) Pull(ctx context.Context, r PullRequest) error {
	for _, ref := range r.Images {
		if !imageRefRE.MatchString(ref) {
			return fmt.Errorf("invalid image reference %q", ref)
		}
		if _, err := o.X.Exec(ctx, "docker", "pull", "--quiet", ref); err != nil {
			return err
		}
	}
	return nil
}

// ReloadHAProxy validates the config inside the running container, then sends
// USR2 for a hitless master-worker reload (plan §9.3).
func (o *Ops) ReloadHAProxy(ctx context.Context) error {
	if _, err := o.X.Exec(ctx, "docker", "exec", "haproxy", "haproxy", "-c", "-f", "/usr/local/etc/haproxy/haproxy.cfg"); err != nil {
		return fmt.Errorf("haproxy config check failed, not reloading: %w", err)
	}
	_, err := o.X.Exec(ctx, "docker", "kill", "-s", "USR2", "haproxy")
	return err
}

// FirewallRequest applies the rendered ruleset with an automatic rollback.
type FirewallRequest struct {
	// ConfirmWithin is how long the controller has to call /v1/firewall/confirm
	// before the previous ruleset is restored (plan §6.4: 60 seconds).
	ConfirmSeconds int `json:"confirm_seconds"`
}

// ErrNoRules means the rendered ruleset has not been written yet.
var ErrNoRules = errors.New("firewall: rendered ruleset is missing")

// ApplyFirewall checks the rendered ruleset with nft -c, saves the current
// table, loads the new one atomically and arms the rollback timer.
func (o *Ops) ApplyFirewall(ctx context.Context, r FirewallRequest) error {
	if _, err := os.Stat(o.RulesPath); err != nil {
		return ErrNoRules
	}
	within := time.Duration(r.ConfirmSeconds) * time.Second
	if within <= 0 {
		within = 60 * time.Second
	}
	if _, err := o.X.Exec(ctx, "nft", "-c", "-f", o.RulesPath); err != nil {
		return fmt.Errorf("ruleset rejected by nft -c: %w", err)
	}
	prev, err := o.X.Exec(ctx, "nft", "list", "table", "inet", o.NftTable)
	if err != nil {
		prev = "" // first apply: rollback means deleting our table
	}
	if err := os.WriteFile(o.BackupPath, []byte(prev), 0o600); err != nil {
		return err
	}
	if _, err := o.X.Exec(ctx, "nft", "-f", o.RulesPath); err != nil {
		return err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.rollback != nil {
		o.rollback.Stop()
	}
	o.rollback = time.AfterFunc(within, func() { _ = o.restoreFirewall(context.Background()) })
	return nil
}

// ConfirmFirewall cancels the pending rollback.
func (o *Ops) ConfirmFirewall() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.rollback == nil {
		return false
	}
	stopped := o.rollback.Stop()
	o.rollback = nil
	return stopped
}

// restoreFirewall puts the previous table back (or removes ours).
func (o *Ops) restoreFirewall(ctx context.Context) error {
	o.mu.Lock()
	o.rollback = nil
	o.mu.Unlock()
	prev, _ := os.ReadFile(o.BackupPath)
	script := "table inet " + o.NftTable + "\ndelete table inet " + o.NftTable + "\n"
	if len(bytes.TrimSpace(prev)) > 0 {
		script += string(prev)
	}
	_, err := o.X.ExecInput(ctx, []byte(script), "nft", "-f", "-")
	return err
}
