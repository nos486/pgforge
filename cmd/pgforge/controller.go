package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/nos486/pgforge/internal/ctlha"
	"github.com/nos486/pgforge/internal/version"
)

// Controller standby (plan §11.15): pgforge controller standby|promote|demote|activate|status.

func cmdController(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: pgforge controller standby|promote|demote|activate|status ...")
	}
	sub, args := args[0], args[1:]
	switch sub {
	case "standby":
		return cmdControllerStandby(args)
	case "promote":
		return cmdControllerPromote(args)
	case "demote":
		return cmdControllerDemote(args)
	case "activate":
		return cmdControllerActivate(args)
	case "status":
		return cmdControllerStatus(args)
	}
	return fmt.Errorf("unknown controller command %q", sub)
}

func cmdControllerStandby(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: pgforge controller standby init|add|remove|list|sync ...")
	}
	sub, args := args[0], args[1:]
	switch sub {
	case "init":
		fs := flag.NewFlagSet("controller standby init", flag.ExitOnError)
		data := fs.String("data", "/app/pgforge/data", "state directory of this (standby) controller")
		name := fs.String("name", "", "name of this standby controller (for example ctl2)")
		primary := fs.String("primary", "", "URL of the active controller (https://ctl1.example:443)")
		caFile := fs.String("cacert", "", "the PGForge internal CA certificate (ca.crt of the active controller)")
		regSrc := fs.String("registry-source", "", "registry of the active controller to mirror (https://registry.pgforge.local:5000); empty: no mirror")
		regDst := fs.String("registry-target", "http://127.0.0.1:5001", "this host's registry")
		force := fs.Bool("force", false, "move an existing (fenced) controller state aside, for failback")
		fs.Parse(args)
		defer keepOwner(*data)()
		pem, err := os.ReadFile(*caFile)
		if err != nil {
			return fmt.Errorf("-cacert: %w", err)
		}
		dst := *regDst
		if *regSrc == "" {
			dst = ""
		}
		res, err := ctlha.Init(ctlha.InitOptions{DataDir: *data, Name: *name, Primary: *primary, CACert: pem,
			RegistrySource: *regSrc, RegistryTarget: dst, Force: *force})
		if err != nil {
			return err
		}
		if res.MovedTo != "" {
			fmt.Printf("the previous controller state is in %s\n", res.MovedTo)
		}
		fmt.Printf("standby %s initialised (key %s)\n\n", *name, res.Key.Fingerprint())
		fmt.Printf("Next:\n  1. Copy %s to the active controller and register it there\n", filepath.Join(*data, ctlha.RegistrationFile))
		fmt.Println("     (it holds no secret): pgforge controller standby add -f standby-registration.json -reason \"...\"")
		fmt.Println("     A second person approves it when four-eyes is on.")
		fmt.Println("  2. Start the controller on this host (pgforge serve); it runs as a standby and pulls every 5 minutes.")
		fmt.Println("  3. Check it: pgforge controller status -data", *data)
		return nil
	case "add":
		fs := flag.NewFlagSet("controller standby add", flag.ExitOnError)
		api := newAPIFlags(fs)
		f := fs.String("f", "standby-registration.json", "the standby's registration file")
		reason := fs.String("reason", "", "why (audited)")
		fs.Parse(args)
		b, err := os.ReadFile(*f)
		if err != nil {
			return err
		}
		var reg ctlha.Registration
		if err := json.Unmarshal(b, &reg); err != nil {
			return fmt.Errorf("%s: %w", *f, err)
		}
		var out map[string]any
		if err := api.call("POST", "/api/v1/controller/standbys", map[string]string{"X-PGForge-Reason": *reason}, reg, &out); err != nil {
			return err
		}
		fmt.Printf("standby %s registered (key %v); it can pull from now on\n", reg.Name, out["fingerprint"])
		return nil
	case "remove":
		fs := flag.NewFlagSet("controller standby remove", flag.ExitOnError)
		api := newAPIFlags(fs)
		name := fs.String("name", "", "standby name")
		reason := fs.String("reason", "", "why (audited)")
		fs.Parse(args)
		if err := api.call("DELETE", "/api/v1/controller/standbys/"+*name, map[string]string{"X-PGForge-Reason": *reason}, nil, nil); err != nil {
			return err
		}
		fmt.Printf("standby %s removed; its token no longer works\n", *name)
		return nil
	case "list":
		fs := flag.NewFlagSet("controller standby list", flag.ExitOnError)
		api := newAPIFlags(fs)
		fs.Parse(args)
		return printHA(api)
	case "sync":
		fs := flag.NewFlagSet("controller standby sync", flag.ExitOnError)
		data := fs.String("data", "/app/pgforge/data", "state directory of this standby")
		mirror := fs.Bool("registry", false, "also mirror the registry now")
		fs.Parse(args)
		defer keepOwner(*data)()
		sb, err := ctlha.Open(*data, version.Version, nil)
		if err != nil {
			return err
		}
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		st, err := sb.SyncOnce(ctx)
		if err != nil {
			return err
		}
		fmt.Printf("archive %s verified (created %s, %d clusters, audit entry %d)\n", st.Archive, st.ArchiveCreated, len(st.Clusters), st.AuditID)
		if *mirror {
			res, err := sb.MirrorOnce(ctx)
			if res != nil {
				fmt.Printf("registry: %d tags, %d copied, %d blobs (%d bytes)\n", res.Tags, res.TagsCopied, res.BlobsCopied, res.Bytes)
			}
			return err
		}
		return nil
	}
	return fmt.Errorf("unknown controller standby command %q", sub)
}

func cmdControllerPromote(args []string) error {
	fs := flag.NewFlagSet("controller promote", flag.ExitOnError)
	data := fs.String("data", "/app/pgforge/data", "state directory of this standby")
	cfg := fs.String("config", "/app/pgforge/config", "controller config directory (receives compat.yaml and catalogs; empty skips)")
	reason := fs.String("reason", "", "why (audited)")
	actorName := fs.String("actor", envOr("SUDO_USER", envOr("USER", "cli")), "name recorded in the audit log")
	oldStopped := fs.Bool("confirm-old-stopped", false, "the old controller is stopped, cut off from the nodes, or will be demoted now")
	moved := fs.Bool("confirm-address-moved", false, "the controller name/address (panel, registry name, NTP) moves to this host")
	loss := fs.Bool("confirm-loss", false, "changes after the newest archive may be lost when the old controller cannot be demoted")
	skipDemote := fs.Bool("skip-demote", false, "do not try to demote the old controller (it is gone)")
	interrupt := fs.Bool("interrupt", false, "take over although the old controller is in the middle of an operation, which is cut off")
	dry := fs.Bool("dry-run", false, "check and show what would happen")
	fs.Parse(args)
	defer keepOwner(*data)()
	sb, err := ctlha.Open(*data, version.Version, nil)
	if err != nil {
		return err
	}
	st, _ := ctlha.LoadState(*data)
	fmt.Println("Promotion checklist:")
	check := func(ok bool, text string) {
		mark := "[ ]"
		if ok {
			mark = "[x]"
		}
		fmt.Printf("  %s %s\n", mark, text)
	}
	check(*oldStopped, "the old controller is stopped, cut off from the nodes, or demoted now")
	check(*moved, "the controller name/address (panel URL, registry.pgforge.local, NTP source) moves to this host")
	check(*loss, "changes after the newest archive are lost unless the old controller is demoted first")
	fmt.Printf("\nNewest archive: %s (created %s), last pull %s", st.Archive, st.ArchiveCreated, st.LastSync)
	if st.LastError != "" {
		fmt.Printf(", last error: %s", st.LastError)
	}
	fmt.Println()
	if st.Registry != nil {
		fmt.Printf("Registry mirror: %d tags at %s, %d errors\n", st.Registry.Tags, st.Registry.At, len(st.Registry.Errors))
	} else if sb.Mirror != nil {
		fmt.Println("Registry mirror: not run yet; re-import the bundle after the promotion")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	res, err := sb.Promote(ctx, ctlha.PromoteOptions{
		Checklist: ctlha.Checklist{OldStopped: *oldStopped, AddressMoved: *moved, LossAccepted: *loss},
		Reason:    *reason, Actor: *actorName, ConfigDir: *cfg, SkipDemote: *skipDemote, Interrupt: *interrupt, DryRun: *dry})
	if err != nil {
		return err
	}
	fmt.Println()
	if res.Demoted {
		fmt.Println("old controller: demoted (read-only)")
	} else if res.DemoteError != "" {
		fmt.Printf("old controller: not reached (%s); it is fenced at each agent once this controller contacts it\n", res.DemoteError)
	}
	if res.FinalSyncError != "" {
		fmt.Printf("final archive failed: %s\n", res.FinalSyncError)
	}
	if len(res.Unusable) > 0 {
		fmt.Printf("these newer archives do not restore, so an older one is used: %s\n", strings.Join(res.Unusable, ", "))
	}
	fmt.Printf("archive: %s (created %s)\nlost changes: %s\n", res.Archive, res.ArchiveCreated, res.LossWindow)
	if res.DryRun {
		fmt.Printf("dry run: would become active with epoch %d\n", res.Epoch)
		return nil
	}
	if res.MovedAside != "" {
		fmt.Printf("files of the standby that were in the way: %s\n", res.MovedAside)
	}
	for _, w := range res.Restore.Warnings {
		fmt.Printf("WARNING: %s\n", w)
	}
	fmt.Printf("\nThis controller is now ACTIVE with epoch %d.\n", res.Epoch)
	fmt.Println("A running pgforge serve on this host restarts itself as active within a minute; otherwise start it.")
	fmt.Println("Then: move the controller address if not done, check every agent under Controller standby in the panel")
	fmt.Println("(each must follow the new epoch), and make the old controller a standby of this one for failback.")
	return nil
}

func cmdControllerDemote(args []string) error {
	fs := flag.NewFlagSet("controller demote", flag.ExitOnError)
	data := fs.String("data", "/app/pgforge/data", "state directory of this (stopped) controller")
	reason := fs.String("reason", "", "why (recorded in the role file)")
	epoch := fs.Int64("epoch", 0, "epoch of the controller that supersedes this one (default: this epoch + 1)")
	fs.Parse(args)
	defer keepOwner(*data)()
	if strings.TrimSpace(*reason) == "" {
		return errors.New("-reason is required")
	}
	r, err := ctlha.LoadRole(*data)
	if err != nil {
		return err
	}
	e := *epoch
	if e == 0 {
		e = r.Epoch + 1
	}
	r, err = ctlha.Fence(*data, e, *reason)
	if err != nil {
		return err
	}
	fmt.Printf("controller fenced (superseded by epoch %d): it serves reads only and changes nothing.\n", r.FencedBy)
	fmt.Println("Make it the standby of the active controller with: pgforge controller standby init -force ...")
	return nil
}

// cmdControllerActivate is the way back for a fenced controller when the one
// that superseded it is gone.
func cmdControllerActivate(args []string) error {
	fs := flag.NewFlagSet("controller activate", flag.ExitOnError)
	data := fs.String("data", "/app/pgforge/data", "state directory of this fenced controller")
	reason := fs.String("reason", "", "why (recorded in the audit log)")
	stopped := fs.Bool("confirm-other-stopped", false, "no other controller of these clusters runs, or it may turn read-only")
	who := fs.String("actor", "cli", "your name for the audit log")
	fs.Parse(args)
	defer keepOwner(*data)()
	if strings.TrimSpace(*reason) == "" {
		return errors.New("-reason is required")
	}
	if !*stopped {
		return errors.New("two active controllers would work against each other: stop the other one, then add -confirm-other-stopped")
	}
	r, err := ctlha.Activate(*data, *who, *reason)
	if err != nil {
		return err
	}
	fmt.Printf("This controller is active again with epoch %d. Restart it: cd /app/pgforge && docker compose restart pgforge\n", r.Epoch)
	fmt.Println("Every agent follows it from its first call and refuses any controller with a lower epoch.")
	return nil
}

func cmdControllerStatus(args []string) error {
	fs := flag.NewFlagSet("controller status", flag.ExitOnError)
	data := fs.String("data", "", "read the local state directory (on a standby, or a stopped controller)")
	api := newAPIFlags(fs)
	fs.Parse(args)
	if *data == "" {
		return printHA(api)
	}
	r, err := ctlha.LoadRole(*data)
	if err != nil {
		return err
	}
	fmt.Printf("role: %s, epoch %d", r.Role, r.Epoch)
	if r.Name != "" {
		fmt.Printf(", name %s", r.Name)
	}
	fmt.Println()
	switch r.Role {
	case ctlha.RoleFenced:
		fmt.Printf("fenced at %s by epoch %d: %s\n", r.FencedAt, r.FencedBy, r.FencedReason)
	case ctlha.RoleActive:
		if r.PromotedAt != "" {
			fmt.Printf("promoted at %s (was the standby of %s)\n", r.PromotedAt, r.PromotedFrom)
		}
	case ctlha.RoleStandby:
		st, err := ctlha.LoadState(*data)
		if err != nil {
			return err
		}
		fmt.Printf("active controller: %s (epoch %d, %s)\n", r.Primary, st.PrimaryEpoch, st.PrimaryVersion)
		age := "never"
		if t, err := time.Parse(time.RFC3339, st.LastSync); err == nil {
			age = time.Since(t).Round(time.Second).String() + " ago"
		}
		fmt.Printf("last pull: %s (%s)\n", st.LastSync, age)
		if st.LastError != "" {
			fmt.Printf("last error (%d in a row): %s\n", st.Failures, st.LastError)
		}
		fmt.Printf("newest archive: %s created %s, %d bytes, audit entry %d\n", st.Archive, st.ArchiveCreated, st.ArchiveBytes, st.AuditID)
		for _, c := range st.Clusters {
			fmt.Printf("  cluster %s version %d\n", c.Name, c.Version)
		}
		if st.Warning != "" {
			fmt.Println("warning:", st.Warning)
		}
		if st.Registry != nil {
			fmt.Printf("registry mirror: %s, %d repositories, %d tags (%d copied), %d errors\n", st.Registry.At, st.Registry.Repos, st.Registry.Tags, st.Registry.TagsCopied, len(st.Registry.Errors))
		}
		if st.RegistryError != "" {
			fmt.Println("registry mirror error:", st.RegistryError)
		}
	}
	return nil
}

func printHA(api *apiClient) error {
	var out struct {
		Role     ctlha.Role `json:"role"`
		Standbys []struct {
			Name        string `json:"name"`
			Fingerprint string `json:"fingerprint"`
			AddedBy     string `json:"added_by"`
			Stale       bool   `json:"stale"`
			LastPull    *struct {
				At      string       `json:"at"`
				From    string       `json:"from"`
				Bytes   int          `json:"bytes"`
				Error   string       `json:"error"`
				Report  ctlha.Report `json:"report"`
				Created string       `json:"archive_created"`
			} `json:"last_pull"`
		} `json:"standbys"`
		Agents []struct {
			Cluster, Node, Error string
			Epoch                int64
		} `json:"agents"`
	}
	if err := api.call("GET", "/api/v1/controller/ha", nil, nil, &out); err != nil {
		return err
	}
	fmt.Printf("role: %s, epoch %d\n", out.Role.Role, out.Role.Epoch)
	if len(out.Standbys) == 0 {
		fmt.Println("no standby controller registered")
	} else {
		tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "STANDBY\tKEY\tLAST PULL\tFROM\tBYTES\tSTATE")
		for _, s := range out.Standbys {
			at, from, state, bytes := "never", "", "stale", 0
			if p := s.LastPull; p != nil {
				at, from, bytes = p.At, p.From, p.Bytes
				if p.Error != "" {
					state = "error: " + p.Error
				} else if !s.Stale {
					state = "ok"
				}
				if p.Report.RegistryError != "" {
					state += "; registry: " + p.Report.RegistryError
				}
			}
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d\t%s\n", s.Name, s.Fingerprint, at, from, bytes, state)
		}
		tw.Flush()
	}
	behind := 0
	for _, a := range out.Agents {
		if a.Error != "" || a.Epoch != out.Role.Epoch {
			behind++
			fmt.Printf("agent %s/%s: epoch %d %s\n", a.Cluster, a.Node, a.Epoch, a.Error)
		}
	}
	if len(out.Agents) > 0 && behind == 0 {
		fmt.Printf("all %d agents follow epoch %d\n", len(out.Agents), out.Role.Epoch)
	}
	return nil
}

// runStandby is pgforge serve on a standby controller: it pulls and
// verifies the active controller's state and mirrors its registry, and
// restarts itself as the active controller after a promotion.
func runStandby(dataDir string, every, mirrorEvery time.Duration, log *slog.Logger) error {
	sb, err := ctlha.Open(dataDir, version.Version, log)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	log.Info("pgforge controller running as a standby", "name", sb.Role.Name, "active", sb.Role.Primary, "interval", every.String())
	var promoted bool
	sb.Run(ctx, every, mirrorEvery, func(r ctlha.Role) {
		promoted = r.Role == ctlha.RoleActive
		log.Warn("the role of this controller changed", "role", r.Role, "epoch", r.Epoch)
	})
	if !promoted {
		return nil
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	log.Warn("restarting as the active controller")
	return syscall.Exec(exe, os.Args, os.Environ())
}
