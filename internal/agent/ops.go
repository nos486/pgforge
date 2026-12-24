package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgfort/internal/spec"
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
	// Optional central logs (monitoring.loki).
	"loki": true, "alloy": true,
	// The second backup repository (backup.repo2).
	"minio": true,
	// The shared address (entry).
	spec.EntryProject: true,
}

var repoInstanceRE = regexp.MustCompile(`^pgbackrest-repo-[a-z0-9][a-z0-9_-]*$`)

// ManagedProject reports whether the agent may manage a compose project: the
// fixed ones and the repository of each cluster that has its own instance.
func ManagedProject(p string) bool { return Projects[p] || repoInstanceRE.MatchString(p) }

var imageRefRE = regexp.MustCompile(`^[a-z0-9][a-z0-9._/-]*(:[0-9]+)?(/[a-z0-9._-]+)*(:[A-Za-z0-9._-]+)?(@sha256:[a-f0-9]{64})?$`)

// Ops are the typed operations the controller can request.
type Ops struct {
	X Executor
	// Root is prepended to the data directories; "" on a node.
	Root string
	Log  *slog.Logger
	// NftTable is the only nftables table PgFort manages (never flush ruleset, §6.4).
	NftTable string
	// RulesPath is where the rendered ruleset lives.
	RulesPath string
	// BackupPath keeps the previous ruleset for rollback.
	BackupPath string
	// Firewalld* are the firewalld backend's paths; empty means the defaults
	// next to RulesPath and BackupPath and under the host root (firewalld.go).
	FirewalldRules, FirewalldPolicy, FirewalldBackup string

	mu       sync.Mutex
	rollback *time.Timer
	// pending is the backend waiting for a confirmation.
	pending string

	tableRuns tableRuns // database browser operations (browser_ops.go)
	pulls     pullRuns  // image pulls (pull.go)
	// changing holds the projects whose containers a call changes now (whole.go).
	changing map[string]chan struct{}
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
	if !ManagedProject(r.Project) {
		return "", fmt.Errorf("project %q is not managed by PgFort", r.Project)
	}
	if r.Pull {
		if _, err := o.X.Exec(ctx, "docker", composeArgs(r.Project, "pull", "--quiet")...); err != nil {
			return "", err
		}
	}
	done, err := o.alone(ctx, r.Project)
	if err != nil {
		return "", err
	}
	defer done()
	ctx, cancel := whole(ctx)
	defer cancel()
	if err := o.makeMounts(r.Project); err != nil {
		return "", err
	}
	args := composeArgs(r.Project, "up", "-d", "--remove-orphans")
	if r.Project == "postgres" {
		o.readyToStop(ctx)
		args = append(args, "--timeout", fmt.Sprint(int(postgresStop.Seconds())))
	}
	out, err := o.X.Exec(ctx, "docker", args...)
	if err != nil {
		return out, err
	}
	return out, o.settled(ctx, r.Project)
}

// postgresStop is how long PostgreSQL may take to stop when its container is
// replaced. It writes every changed page first; on a server with much memory and
// a slow disk that is longer than the two minutes of the compose file, after
// which it would be killed and have to replay WAL. Together with checkpointLimit
// it stays below the 15 minutes the controller waits for an answer.
const (
	postgresStop    = 10 * time.Minute
	checkpointLimit = 4 * time.Minute
)

// readyToStop writes the changed pages out while PostgreSQL still works, when
// its container is about to be replaced: the stop then takes seconds.
func (o *Ops) readyToStop(ctx context.Context) {
	if names, err := o.ComposeRecreates(ctx, "postgres"); err != nil || len(names) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, checkpointLimit)
	defer cancel()
	_ = o.Checkpoint(ctx) // PostgreSQL may be down
}

var recreateRE = regexp.MustCompile(`Container (\S+)\s+Recreate`)

// ComposeRecreates lists the containers that "docker compose up -d" would
// replace now, because the compose file, its .env or the image changed.
// Nothing is touched.
func (o *Ops) ComposeRecreates(ctx context.Context, project string) ([]string, error) {
	if !ManagedProject(project) {
		return nil, fmt.Errorf("project %q is not managed by PgFort", project)
	}
	args := composeArgs(project, "up", "-d", "--remove-orphans")
	args = append([]string{args[0], "--dry-run"}, args[1:]...)
	// Compose reports its steps on stderr.
	out, err := o.X.Exec(ctx, "sh", append([]string{"-c", `exec docker "$@" 2>&1`, "sh"}, args...)...)
	if err != nil {
		return nil, fmt.Errorf("%w %s", err, strings.TrimSpace(out))
	}
	if !strings.Contains(out, "Container ") {
		return nil, fmt.Errorf("unexpected output of docker compose --dry-run: %q", strings.TrimSpace(out))
	}
	names := []string{}
	for _, m := range recreateRE.FindAllStringSubmatch(out, -1) {
		if !slices.Contains(names, m[1]) {
			names = append(names, m[1])
		}
	}
	return names, nil
}

// How long a container must have been up to count as started, and how long
// to wait for that ("up -d" also succeeds for a container that then exits
// and restarts forever).
const (
	settleUptime = 3 * time.Second
	settleWait   = 15 * time.Second
)

// settled waits until every container of the project has stayed up for
// settleUptime. A container that keeps exiting is an error with its last
// log lines.
func (o *Ops) settled(ctx context.Context, project string) error {
	ids, err := o.X.Exec(ctx, "docker", composeArgs(project, "ps", "--all", "--quiet")...)
	if err != nil {
		return err
	}
	list := strings.Fields(ids)
	if len(list) == 0 {
		return nil
	}
	args := append([]string{"inspect", "--format", "{{.Name}} {{.State.Status}} {{.State.StartedAt}}"}, list...)
	deadline := time.Now().Add(settleWait)
	kicked := map[string]bool{}
	for {
		out, err := o.X.Exec(ctx, "docker", args...)
		if err != nil {
			return err
		}
		name, state := unsettled(out, time.Now())
		if name == "" {
			return nil
		}
		if state == "restarting" && !kicked[name] {
			// It may have failed on files this rollout has just replaced; do
			// not sit out Docker's back-off of up to a minute.
			kicked[name] = true
			if _, err := o.X.Exec(ctx, "docker", "restart", name); err != nil {
				return err
			}
			continue
		}
		if time.Now().After(deadline) {
			logs, _ := o.X.Exec(ctx, "sh", "-c", `docker logs --tail 5 "$1" 2>&1`, "sh", name)
			return fmt.Errorf("container %s does not stay up (%s): %s", name, state, strings.TrimSpace(logs))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// unsettled returns the first container that is not running for at least
// settleUptime, from "name status startedAt" lines.
func unsettled(inspect string, now time.Time) (name, state string) {
	for _, l := range strings.Split(inspect, "\n") {
		f := strings.Fields(l)
		if len(f) != 3 {
			continue
		}
		at, err := time.Parse(time.RFC3339Nano, f[2])
		if f[1] != "running" || err != nil || now.Sub(at) < settleUptime {
			return strings.TrimPrefix(f[0], "/"), f[1]
		}
	}
	return "", ""
}

// ComposePS returns the JSON state of the project's containers.
func (o *Ops) ComposePS(ctx context.Context, project string) (string, error) {
	if !ManagedProject(project) {
		return "", fmt.Errorf("project %q is not managed by PgFort", project)
	}
	return o.X.Exec(ctx, "docker", composeArgs(project, "ps", "--all", "--format", "json")...)
}

// PullRequest pre-pulls images before a rollout (plan §13b.4).
type PullRequest struct {
	Images []string `json:"images"`
	// First is the first question of a caller.
	First bool `json:"-"`
}

// Pull pulls every image; a rollout must not start unless all succeed.
func (o *Ops) Pull(ctx context.Context, r PullRequest) error {
	for _, ref := range r.Images {
		if !imageRefRE.MatchString(ref) {
			return fmt.Errorf("invalid image reference %q", ref)
		}
		if err := o.pullOne(ctx, ref); err != nil {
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
	return o.signal(ctx, "haproxy", "USR2")
}

// signal sends a reload signal to a container's main process from inside the
// container. "docker kill -s" would mark the container as stopped by hand,
// and Docker then leaves it down after the next reboot (restart:
// unless-stopped).
func (o *Ops) signal(ctx context.Context, container, sig string) error {
	_, err := o.X.Exec(ctx, "docker", "exec", container, "sh", "-c", "kill -"+sig+" 1")
	return err
}

// FirewallRequest applies the rendered ruleset with an automatic rollback.
type FirewallRequest struct {
	// ConfirmWithin is how long the controller has to call /v1/firewall/confirm
	// before the previous ruleset is restored (plan §6.4: 60 seconds).
	ConfirmSeconds int `json:"confirm_seconds"`
	// Backend is "nftables" (default), "firewalld" (plan §5b.4, firewalld.go)
	// or "none", which takes PgFort's own rules away and needs no confirmation.
	Backend string `json:"backend,omitempty"`
}

// ErrNoRules means the rendered ruleset has not been written yet.
var ErrNoRules = errors.New("firewall: rendered ruleset is missing")

// ApplyFirewall checks the rendered ruleset with nft -c, saves the current
// table, loads the new one atomically and arms the rollback timer.
func (o *Ops) ApplyFirewall(ctx context.Context, r FirewallRequest) error {
	// The new rules may cut the request itself, and the way back must be set.
	ctx, cancel := whole(ctx)
	defer cancel()
	within := time.Duration(r.ConfirmSeconds) * time.Second
	if within <= 0 {
		within = 60 * time.Second
	}
	switch r.Backend {
	case "firewalld":
		return o.applyFirewalld(ctx, within)
	case "none":
		return o.dropFirewall(ctx)
	case "", "nftables":
	default:
		return fmt.Errorf("unknown firewall backend %q", r.Backend)
	}
	if _, err := os.Stat(o.RulesPath); err != nil {
		return ErrNoRules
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
	o.pending = "nftables"
	return nil
}

// dropFirewall takes away what PgFort itself put into the firewall, and
// nothing else. On a server where it never loaded rules it changes nothing.
func (o *Ops) dropFirewall(ctx context.Context) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.rollback != nil {
		o.rollback.Stop()
		o.rollback = nil
	}
	o.pending = ""
	if err := os.Remove(o.confirmedPath()); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err // the agent would load it again at its next start
	}
	if _, err := o.X.Exec(ctx, "nft", "list", "table", "inet", o.NftTable); err == nil {
		if _, err := o.X.Exec(ctx, "nft", "delete", "table", "inet", o.NftTable); err != nil {
			return err
		}
	}
	_, policy, _ := o.firewalldPaths()
	if err := os.Remove(policy); err == nil {
		return o.reloadFirewalld(ctx)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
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
	if stopped {
		o.keepFirewall()
	}
	return stopped
}

// confirmedPath holds the last confirmed ruleset. nftables rules live only in
// the kernel, so RestoreFirewallAtStart loads them again after a reboot.
func (o *Ops) confirmedPath() string {
	return filepath.Join(filepath.Dir(o.BackupPath), "nftables.confirmed")
}

func (o *Ops) keepFirewall() {
	if o.pending != "nftables" {
		_ = os.Remove(o.confirmedPath()) // firewalld keeps its own policy across reboots
		return
	}
	if b, err := os.ReadFile(o.RulesPath); err == nil {
		_ = writeAtomic(o.confirmedPath(), b, 0o600)
	}
}

// RestoreFirewallAtStart loads the last confirmed ruleset when the agent
// starts: after a reboot the kernel has none, and after a crash inside the
// confirmation window it may hold one that was never confirmed.
func (o *Ops) RestoreFirewallAtStart(ctx context.Context) (bool, error) {
	p := o.confirmedPath()
	if _, err := os.Stat(p); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	_, err := o.X.Exec(ctx, "nft", "-f", p)
	return err == nil, err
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

// PGSettingsRequest asks for the effective value of parameters on this node.
type PGSettingsRequest struct {
	Names []string `json:"names"`
}

// PGSetting is one row of pg_settings.
type PGSetting struct {
	Setting        string `json:"setting"`
	PendingRestart bool   `json:"pending_restart"`
}

// PGSettings is what the node's PostgreSQL reports (plan §8b.1: the agent
// confirms the effective value, file errors and ALTER SYSTEM drift).
type PGSettings struct {
	Settings map[string]PGSetting `json:"settings"`
	// FileErrors are pg_file_settings rows with an error that is not just a
	// valid value waiting for a restart: an invalid value that reload ignored.
	FileErrors []string `json:"file_errors"`
	// AutoConf are parameters set in postgresql.auto.conf (ALTER SYSTEM): drift.
	AutoConf []string `json:"auto_conf"`
	// AutoConfValues are their values (the last line wins, as in PostgreSQL).
	AutoConfValues map[string]string `json:"auto_conf_values,omitempty"`
	// HBAErrors are pg_hba.conf lines PostgreSQL could not load.
	HBAErrors []string `json:"hba_errors,omitempty"`
	// AnyPendingRestart is true if any parameter waits for a restart.
	AnyPendingRestart bool `json:"any_pending_restart"`
}

var guc = regexp.MustCompile(`^[a-z_][a-z0-9_.]*$`)

// PGSettings queries the local PostgreSQL through the postgres container
// (peer authentication on the Unix socket, read-only query).
func (o *Ops) PGSettings(ctx context.Context, r PGSettingsRequest) (*PGSettings, error) {
	for _, n := range r.Names {
		if !guc.MatchString(n) {
			return nil, fmt.Errorf("invalid parameter name %q", n)
		}
	}
	q := `SELECT json_build_object(
  'settings', (SELECT coalesce(json_object_agg(name, json_build_object('setting', setting, 'pending_restart', pending_restart)), '{}')
               FROM pg_settings WHERE name = ANY(string_to_array('` + strings.Join(r.Names, ",") + `', ','))),
  'file_errors', (SELECT coalesce(json_agg(coalesce(f.name, f.sourcefile) || ' = ' || coalesce(f.setting, '') || ': ' || f.error), '[]')
                  FROM pg_file_settings f WHERE f.error IS NOT NULL
                  AND NOT EXISTS (SELECT 1 FROM pg_settings s WHERE s.name = f.name AND s.pending_restart)),
  'auto_conf', (SELECT coalesce(json_agg(DISTINCT name), '[]') FROM pg_file_settings WHERE sourcefile LIKE '%postgresql.auto.conf' AND name IS NOT NULL),
  'auto_conf_values', (SELECT coalesce(json_object_agg(name, setting ORDER BY seqno), '{}') FROM pg_file_settings WHERE sourcefile LIKE '%postgresql.auto.conf' AND name IS NOT NULL),
  'hba_errors', (SELECT coalesce(json_agg(line_number || ': ' || error), '[]') FROM pg_hba_file_rules WHERE error IS NOT NULL),
  'any_pending_restart', (SELECT bool_or(pending_restart) FROM pg_settings))`
	out, err := o.psql(ctx, "postgres", q)
	if err != nil {
		return nil, err
	}
	var s PGSettings
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &s); err != nil {
		return nil, fmt.Errorf("unexpected psql output: %w", err)
	}
	return &s, nil
}
