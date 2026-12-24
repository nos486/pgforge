package agent

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/nos486/pgfort/internal/render"
)

// firewalld backend (plan §5b.4). On RHEL the organization usually owns
// firewalld, so PgFort never stops it and never touches its zones. The agent
// owns exactly one file, /etc/firewalld/policies/pgfort.xml: a policy from
// ANY zone to the HOST that accepts PgFort's sources and drops the rest on
// PgFort's own ports. Applying it has the same safety as nftables: the
// previous file is kept, and unless the controller confirms over a new
// connection within the window, the previous state comes back.

const (
	firewalldBus  = "org.fedoraproject.FirewallD1"
	firewalldPath = "/org/fedoraproject/FirewallD1"
	// FirewalldPolicyName is the only firewalld object PgFort manages.
	FirewalldPolicyName = "pgfort"
)

// ErrNoFirewalldPolicy means the rendered policy has not been written yet.
var ErrNoFirewalldPolicy = errors.New("firewall: rendered firewalld policy is missing")

func (o *Ops) firewalldPaths() (rules, policy, backup string) {
	rules, policy, backup = o.FirewalldRules, o.FirewalldPolicy, o.FirewalldBackup
	if rules == "" {
		rules = filepath.Join(filepath.Dir(o.RulesPath), "firewalld.xml")
	}
	if policy == "" {
		policy = rp("/etc/firewalld/policies/" + FirewalldPolicyName + ".xml")
	}
	if backup == "" {
		backup = filepath.Join(filepath.Dir(o.BackupPath), "firewalld.prev")
	}
	return rules, policy, backup
}

// firewalld calls one method of firewalld's D-Bus API (the agent container
// mounts the host's system bus socket).
func (o *Ops) firewalld(ctx context.Context, iface, method string) (string, error) {
	return o.X.Exec(ctx, "dbus-send", "--system", "--print-reply", "--reply-timeout=60000",
		"--dest="+firewalldBus, firewalldPath, iface+"."+method)
}

// applyFirewalld validates the rendered policy, keeps the current one, puts
// the new one in place, reloads firewalld and arms the rollback timer. The
// nftables table of the other backend is removed (and comes back on rollback),
// because its drop policy would still apply next to firewalld.
func (o *Ops) applyFirewalld(ctx context.Context, within time.Duration) error {
	rules, policy, backup := o.firewalldPaths()
	b, err := os.ReadFile(rules)
	if err != nil {
		return ErrNoFirewalldPolicy
	}
	if _, err := render.ParseFirewalld(b); err != nil {
		return err
	}
	if _, err := o.firewalld(ctx, firewalldBus, "getDefaultZone"); err != nil {
		return fmt.Errorf("firewalld is not reachable over the system bus (is it running?): %w", err)
	}
	prev, err := os.ReadFile(policy)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	// An empty backup means there was no policy: rollback removes ours.
	if err := os.WriteFile(backup, prev, 0o600); err != nil {
		return err
	}
	nftPrev, err := o.X.Exec(ctx, "nft", "list", "table", "inet", o.NftTable)
	if err != nil {
		nftPrev = ""
	}
	if err := os.WriteFile(o.BackupPath, []byte(nftPrev), 0o600); err != nil {
		return err
	}
	if err := writeAtomic(policy, b, 0o644); err != nil {
		return err
	}
	fail := func(err error) error {
		return errors.Join(fmt.Errorf("firewalld: %w; previous state restored", err), o.restoreFirewalld(ctx))
	}
	if err := o.reloadFirewalld(ctx); err != nil {
		return fail(err)
	}
	out, err := o.firewalld(ctx, firewalldBus+".policy", "getPolicies")
	if err != nil {
		return fail(err)
	}
	if !strings.Contains(out, `string "`+FirewalldPolicyName+`"`) {
		return fail(errors.New("policy " + FirewalldPolicyName + " was not loaded (needs firewalld 0.9 or later; see journalctl -u firewalld)"))
	}
	if strings.TrimSpace(nftPrev) != "" {
		if _, err := o.X.Exec(ctx, "nft", "delete", "table", "inet", o.NftTable); err != nil {
			return fail(err)
		}
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.rollback != nil {
		o.rollback.Stop()
	}
	o.rollback = time.AfterFunc(within, func() { _ = o.restoreFirewalld(context.Background()) })
	o.pending = "firewalld"
	return nil
}

func (o *Ops) reloadFirewalld(ctx context.Context) error {
	_, err := o.firewalld(ctx, firewalldBus, "reload")
	return err
}

// restoreFirewalld puts the previous policy back (or removes ours), reloads
// firewalld and reloads the nftables table if one was removed.
func (o *Ops) restoreFirewalld(ctx context.Context) error {
	o.mu.Lock()
	o.rollback = nil
	o.mu.Unlock()
	_, policy, backup := o.firewalldPaths()
	var errs []error
	prev, err := os.ReadFile(backup)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		errs = append(errs, err)
	}
	if len(prev) == 0 {
		if err := os.Remove(policy); err != nil && !errors.Is(err, fs.ErrNotExist) {
			errs = append(errs, err)
		}
	} else if err := writeAtomic(policy, prev, 0o644); err != nil {
		errs = append(errs, err)
	}
	errs = append(errs, o.reloadFirewalld(ctx))
	if nftPrev, _ := os.ReadFile(o.BackupPath); len(strings.TrimSpace(string(nftPrev))) > 0 {
		script := "table inet " + o.NftTable + "\ndelete table inet " + o.NftTable + "\n" + string(nftPrev)
		_, err := o.X.ExecInput(ctx, []byte(script), "nft", "-f", "-")
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// DropFirewall takes PgFort's own rules out of the firewall of the node.
func (c *Client) DropFirewall(ctx context.Context) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/firewall/apply", FirewallRequest{Backend: "none"}, &out)
}

// ApplyFirewalld loads the rendered firewalld policy with a rollback timer;
// ConfirmFirewall confirms it like the nftables ruleset.
func (c *Client) ApplyFirewalld(ctx context.Context, confirmSeconds int) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/firewall/apply", FirewallRequest{ConfirmSeconds: confirmSeconds, Backend: "firewalld"}, &out)
}
