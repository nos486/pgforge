package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/controller"
	"github.com/nos486/pgforge/internal/ctlbackup"
	"github.com/nos486/pgforge/internal/ctlha"
	"github.com/nos486/pgforge/internal/store"
	"github.com/nos486/pgforge/internal/version"
)

// Controller backup and restore (plan §11.15).

type ctlBackupConf struct {
	dir, at, recipient, registry string
	keep                         int
	stateSync                    time.Duration
}

func ctlBackupFlags(fs *flag.FlagSet) *ctlBackupConf {
	c := &ctlBackupConf{}
	fs.StringVar(&c.dir, "controller-backup-dir", "/app/pgforge/backups", "directory of the nightly controller backups")
	fs.StringVar(&c.at, "controller-backup-at", "02:30", `daily time (HH:MM, local) of the controller backup, or "off"`)
	fs.IntVar(&c.keep, "controller-backup-keep", 14, "controller backups kept locally")
	fs.StringVar(&c.recipient, "recovery-pub", "", "public recovery key the backups are encrypted to (default: DATA/recovery.pub)")
	fs.StringVar(&c.registry, "registry-data", "/app/registry/data", "registry data directory (only tag -> digest links are backed up)")
	fs.DurationVar(&c.stateSync, "state-sync-interval", time.Minute, "how often each node gets the current desired state of its cluster, for adopt (0 disables)")
	return c
}

// scheduler builds the nightly backup. Without a recovery key it waits for one
// (the panel asks for it).
func (c *ctlBackupConf) scheduler(st *store.Store, dataDir, configDir string, srv *controller.Server, log *slog.Logger) (*ctlbackup.Scheduler, error) {
	if c.at != "off" {
		if err := ctlbackup.ValidateAt(c.at); err != nil {
			return nil, err
		}
	}
	p := c.recipient
	if p == "" {
		p = filepath.Join(dataDir, "recovery.pub")
	}
	key, err := ctlbackup.LoadRecoveryKey(p)
	if errors.Is(err, os.ErrNotExist) && c.recipient == "" {
		log.Warn("controller backups are off: no recovery key; create it in the panel, or with pgforge backup-controller keygen and put the .pub file here", "file", p)
		key, err = nil, nil
	}
	if err != nil {
		return nil, err
	}
	if key != nil && key.HasPrivate() {
		return nil, fmt.Errorf("%s holds a private recovery key; give the controller only the public key", p)
	}
	return &ctlbackup.Scheduler{Store: st, DataDir: dataDir, ConfigDir: configDir, RegistryDir: c.registry,
		Dir: c.dir, Recipient: key, KeyFile: p, At: c.at, Keep: c.keep, Version: version.Version,
		Ship: srv.ShipControllerBackup, Log: log}, nil
}

func cmdBackupController(args []string) error {
	sub := "create"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		sub, args = args[0], args[1:]
	}
	switch sub {
	case "keygen":
		fs := flag.NewFlagSet("backup-controller keygen", flag.ExitOnError)
		out := fs.String("out", "recovery", "output prefix (PREFIX.key private, PREFIX.pub public)")
		fs.Parse(args)
		if _, err := os.Stat(*out + ".key"); err == nil {
			return fmt.Errorf("%s.key exists", *out)
		}
		k, err := ctlbackup.GenerateRecoveryKey()
		if err != nil {
			return err
		}
		priv, err := k.MarshalPrivate()
		if err != nil {
			return err
		}
		if err := os.WriteFile(*out+".key", priv, 0o600); err != nil {
			return err
		}
		if err := os.WriteFile(*out+".pub", k.MarshalPublic(), 0o644); err != nil {
			return err
		}
		fmt.Printf("recovery key %s\n  %s.pub  copy to the controller as /app/pgforge/data/recovery.pub\n  %s.key  keep OFFLINE (two copies); it is the only way to open the backups\n", k.Fingerprint(), *out, *out)
		return nil
	case "create":
		fs := flag.NewFlagSet("backup-controller", flag.ExitOnError)
		data := fs.String("data", "/app/pgforge/data", "controller state directory")
		cfg := fs.String("config", "/app/pgforge/config", "controller config directory (empty skips it)")
		reg := fs.String("registry-data", "/app/registry/data", "registry data directory (tag links only; empty skips it)")
		recip := fs.String("recipient", "", "public recovery key (default: DATA/recovery.pub)")
		passFile := fs.String("passphrase-file", "", "encrypt with a passphrase from this file instead of the recovery key")
		out := fs.String("o", "", "output file (default: pgforge-controller-<time>.pgfbak)")
		unseal := fs.String("unseal-passphrase-file", "", "file with the passphrase of a sealed master key")
		fs.Parse(args)
		defer keepOwner(*data)()
		if _, err := os.Stat(filepath.Join(*data, "pgforge.db")); err != nil {
			return fmt.Errorf("%s has no controller state (pgforge.db)", *data)
		}
		var key ctlbackup.Key
		if *passFile != "" {
			p, err := readPassphrase(*passFile)
			if err != nil {
				return err
			}
			key.Passphrase = p
		} else {
			p := *recip
			if p == "" {
				p = filepath.Join(*data, "recovery.pub")
			}
			k, err := ctlbackup.LoadRecoveryKey(p)
			if err != nil {
				return fmt.Errorf("recovery key: %w (create one with pgforge backup-controller keygen, or use -passphrase-file)", err)
			}
			key.Recovery = k.Public()
		}
		st, err := openStoreHere(*data, *unseal)
		if err != nil {
			return err
		}
		defer st.Close()
		ctx := context.Background()
		plain, m, err := ctlbackup.Create(ctx, ctlbackup.Options{Store: st, DataDir: *data, ConfigDir: *cfg, RegistryDir: *reg, Version: version.Version})
		if err != nil {
			return err
		}
		sealed, err := ctlbackup.Seal(plain, key)
		if err != nil {
			return err
		}
		if *out == "" {
			*out = "pgforge-controller-" + time.Now().UTC().Format("20060102T150405Z") + ctlbackup.Ext
		}
		if err := os.WriteFile(*out, sealed, 0o600); err != nil {
			return err
		}
		desc, _ := ctlbackup.Describe(sealed)
		_ = st.Audit(ctx, "cli", "controller.backup", filepath.Base(*out), fmt.Sprintf("size=%d clusters=%d encryption=%s", len(sealed), len(m.Clusters), desc))
		fmt.Printf("wrote %s (%d bytes, %d files, %d clusters, %d registry tags, encrypted with %s)\n", *out, len(sealed), len(m.Files), len(m.Clusters), len(m.Registry), desc)
		for _, s := range m.Skipped {
			fmt.Println("  skipped", s)
		}
		return nil
	case "list":
		fs := flag.NewFlagSet("backup-controller list", flag.ExitOnError)
		dir := fs.String("dir", "/app/pgforge/backups", "backup directory")
		fs.Parse(args)
		files, err := ctlbackup.List(*dir)
		if err != nil {
			return err
		}
		for _, f := range files {
			fmt.Printf("%s  %10d  %s\n", f.ModTime, f.Size, f.Name)
		}
		return nil
	case "verify":
		fs := flag.NewFlagSet("backup-controller verify", flag.ExitOnError)
		keyFile := fs.String("key", "", "private recovery key")
		passFile := fs.String("passphrase-file", "", "passphrase file")
		fs.Parse(args)
		if fs.NArg() != 1 {
			return errors.New("usage: pgforge backup-controller verify -key FILE|-passphrase-file FILE ARCHIVE")
		}
		key, sealed, err := openArgs(*keyFile, *passFile, fs.Arg(0))
		if err != nil {
			return err
		}
		c, err := ctlbackup.Read(sealed, key)
		if err != nil {
			return err
		}
		m := c.Manifest
		fmt.Printf("%s: ok\n  created %s on %s by pgforge %s\n  %d files, audit head %d\n", fs.Arg(0), m.CreatedAt, m.Host, m.Version, len(m.Files), m.AuditID)
		for _, cl := range m.Clusters {
			fmt.Printf("  cluster %s version %d\n", cl.Name, cl.Version)
		}
		if len(m.Registry) > 0 {
			fmt.Printf("  %d registry tags (re-import the bundle to bring their blobs back)\n", len(m.Registry))
		}
		return nil
	}
	return fmt.Errorf("unknown backup-controller command %q", sub)
}

func cmdRestore(args []string) error {
	fs := flag.NewFlagSet("restore", flag.ExitOnError)
	data := fs.String("data", "/app/pgforge/data", "controller state directory to restore into")
	cfg := fs.String("config", "", "also restore the archived config directory here (e.g. /app/pgforge/config)")
	keyFile := fs.String("key", "", "private recovery key")
	passFile := fs.String("passphrase-file", "", "passphrase file (for passphrase archives)")
	force := fs.Bool("force", false, "move an existing state directory aside (DATA.pre-restore-<time>)")
	fs.Parse(args)
	defer keepOwner(*data)()
	if fs.NArg() != 1 {
		return errors.New("usage: pgforge restore [-data DIR] -key FILE|-passphrase-file FILE [-force] ARCHIVE (stop the controller first)")
	}
	key, sealed, err := openArgs(*keyFile, *passFile, fs.Arg(0))
	if err != nil {
		return err
	}
	res, err := ctlbackup.Restore(context.Background(), sealed, key, ctlbackup.RestoreOptions{DataDir: *data, ConfigDir: *cfg, Force: *force, Actor: "cli"})
	if err != nil {
		return err
	}
	role, err := ctlha.RaiseEpoch(*data)
	if err != nil {
		return fmt.Errorf("the state is restored, but its role file is not readable: %w", err)
	}
	m := res.Manifest
	fmt.Printf("restored %d files into %s from the archive of %s (host %s, pgforge %s)\n", res.Files, *data, m.CreatedAt, m.Host, m.Version)
	if res.Config > 0 {
		fmt.Printf("restored %d config files into %s\n", res.Config, *cfg)
	}
	if res.MovedTo != "" {
		fmt.Printf("the previous state is in %s\n", res.MovedTo)
	}
	for _, w := range res.Warnings {
		fmt.Printf("WARNING: %s\n", w)
	}
	if role.Role == ctlha.RoleActive {
		fmt.Printf("this controller has epoch %d now: every agent refuses the old one, should it come back\n", role.Epoch)
	} else {
		fmt.Printf("this controller is %s; to work with it: pgforge controller activate -data %s -reason ... -confirm-other-stopped\n", role.Role, *data)
	}
	for _, c := range m.Clusters {
		fmt.Printf("  cluster %s version %d\n", c.Name, c.Version)
	}
	fmt.Println("database integrity and the audit chain are verified. Start the controller, then check the Drift page of every cluster:")
	fmt.Println("changes made after the archive was written (break-glass, patronictl edit-config) show up there.")
	if len(m.Registry) > 0 {
		fmt.Printf("the registry held %d tags: re-import the signed bundle if /app/registry/data was lost.\n", len(m.Registry))
	}
	return nil
}

func openArgs(keyFile, passFile, archive string) (ctlbackup.Key, []byte, error) {
	var key ctlbackup.Key
	sealed, err := os.ReadFile(archive)
	if err != nil {
		return key, nil, err
	}
	switch {
	case keyFile != "" && passFile != "":
		return key, nil, errors.New("give -key or -passphrase-file, not both")
	case keyFile != "":
		k, err := ctlbackup.LoadRecoveryKey(keyFile)
		if err != nil {
			return key, nil, err
		}
		key.Recovery = k
	case passFile != "":
		p, err := readPassphrase(passFile)
		if err != nil {
			return key, nil, err
		}
		key.Passphrase = p
	default:
		desc, _ := ctlbackup.Describe(sealed)
		return key, nil, fmt.Errorf("the archive is encrypted with %s: give -key or -passphrase-file", desc)
	}
	return key, sealed, nil
}

func readPassphrase(p string) ([]byte, error) {
	b, err := os.ReadFile(p)
	if err != nil {
		return nil, err
	}
	return []byte(strings.TrimRight(string(b), "\r\n")), nil
}
