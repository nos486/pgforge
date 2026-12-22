package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/store"
)

// cmdUndoUpdate goes back to the version and the database from before an
// update of the controller (docs/offline.md). Starting the old version alone
// keeps the present database and is enough in most cases; this is for a
// database the old version cannot use.
func cmdUndoUpdate(args []string) error {
	fs := flag.NewFlagSet("undo-update", flag.ExitOnError)
	data := fs.String("data", "/app/pgforge/data", "controller state directory")
	to := fs.String("to", "", "version to go back to (default: the one before the last update)")
	yes := fs.Bool("yes", false, "do it; without this only the plan is shown")
	fs.Parse(args)

	cur := store.StateVersion(*data)
	all, err := store.UpdateCopies(*data)
	if err != nil {
		return err
	}
	c := pickCopy(all, cur, *to)
	if c == nil {
		for _, x := range all {
			fmt.Printf("  %s  version %s\n", x.Time.Format(time.RFC3339), x.Version)
		}
		return fmt.Errorf("no copy of the database to go back to in %s", filepath.Join(*data, store.CopiesDir))
	}
	compose := filepath.Join(filepath.Dir(filepath.Clean(*data)), "compose", c.Version+".yml")
	if _, err := os.Stat(compose); err != nil {
		compose = ""
	}
	fmt.Printf("from version %s back to %s, with the database of %s\n", cur, c.Version, c.Time.Format(time.RFC3339))
	fmt.Println("Everything done in the panel since then is forgotten, new passwords included. The clusters themselves are not changed.")
	if !*yes {
		if compose != "" {
			fmt.Printf("To go back and keep everything, start the old version only:\n  docker compose -f %s up -d\n", compose)
		}
		return errors.New("nothing was changed; add -yes to go on")
	}
	docker := func(args ...string) error {
		cmd := exec.Command("docker", args...)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		return cmd.Run()
	}
	if out, err := exec.Command("docker", "ps", "-q", "-f", "name=^pgforge$").Output(); err != nil {
		return fmt.Errorf("docker ps, to see whether the controller runs: %w", err)
	} else if strings.TrimSpace(string(out)) != "" {
		if err := docker("stop", "-t", "30", "pgforge"); err != nil {
			return fmt.Errorf("stop the controller: %w", err)
		}
	}
	defer keepOwner(*data)()
	kept, err := store.UndoUpdate(context.Background(), *data, *c, time.Now())
	if err != nil {
		return fmt.Errorf("%w (the controller is stopped: docker start pgforge)", err)
	}
	keepOwner(*data)() // before the controller starts
	fmt.Println("the database is back; the one that was replaced is kept in", kept.Path)
	if compose == "" {
		fmt.Printf("now start version %s: set PGFORGE_VERSION=%s in /app/pgforge/.env and run docker compose up -d in /app/pgforge\n", c.Version, c.Version)
		return nil
	}
	return docker("compose", "-f", compose, "up", "-d")
}

// pickCopy returns the newest copy of version to, or of any version but cur.
func pickCopy(all []store.UpdateCopy, cur, to string) *store.UpdateCopy {
	for i, c := range all {
		if to != "" && c.Version == to || to == "" && c.Version != cur {
			return &all[i]
		}
	}
	return nil
}
