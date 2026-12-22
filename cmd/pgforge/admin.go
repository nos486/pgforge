package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/nos486/pgforge/internal/controller"
	"github.com/nos486/pgforge/internal/store"
)

// cmdAdmin works on the controller's state directly, on the controller
// host: the way back in when every admin is locked out (plan §14).
func cmdAdmin(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: pgforge admin user|users|bootstrap-token ... -data DIR")
	}
	fs := flag.NewFlagSet("admin "+args[0], flag.ExitOnError)
	dataDir := fs.String("data", "/app/pgforge/data", "state directory")
	name := fs.String("name", "", "user name")
	role := fs.String("role", "", "viewer, auditor, operator, dba or admin")
	disable := fs.Bool("disable", false, "disable the user")
	resetTOTP := fs.Bool("reset-totp", false, "turn off the user's two-factor sign-in")
	fs.Parse(args[1:])
	defer keepOwner(*dataDir)()
	st, err := store.Open(*dataDir)
	if err != nil {
		return err
	}
	defer st.Close()
	ctx := context.Background()
	const who = "local-admin"
	switch args[0] {
	case "users":
		l, err := st.Users(ctx)
		if err != nil {
			return err
		}
		for _, u := range l {
			fmt.Printf("%-24s %-9s %-6s totp=%-5v disabled=%v last_login=%s\n", u.Name, u.Role, u.Source, u.TOTPEnabled, u.Disabled, u.LastLogin)
		}
		return nil
	case "user":
		if *name == "" {
			return errors.New("-name is required")
		}
		u, err := st.GetUser(ctx, *name)
		if errors.Is(err, store.ErrNotFound) {
			u, err = &store.User{Name: *name, Source: "local"}, nil
		}
		if err != nil {
			return err
		}
		if *role != "" {
			if _, ok := controller.Roles[*role]; !ok {
				return fmt.Errorf("unknown role %q", *role)
			}
			u.Role = *role
		}
		if u.Role == "" {
			return errors.New("-role is required for a new user")
		}
		u.Disabled = *disable
		pw := ""
		if u.Source == "local" {
			// The password comes from stdin (or PGFORGE_PASSWORD), never argv.
			pw = os.Getenv("PGFORGE_PASSWORD")
			if pw == "" {
				fmt.Fprint(os.Stderr, "new password (empty keeps the current one): ")
				line, _ := bufio.NewReader(os.Stdin).ReadString('\n')
				pw = strings.TrimRight(line, "\r\n")
			}
			if pw != "" && len(pw) < 12 {
				return errors.New("a password needs at least 12 characters")
			}
		}
		if err := st.PutUser(ctx, *u, pw, who); err != nil {
			return err
		}
		if *resetTOTP {
			if err := st.SetTOTP(ctx, *name, nil, false, who); err != nil {
				return err
			}
		}
		if err := st.Unlock(ctx, *name); err != nil {
			return err
		}
		fmt.Printf("user %s: role %s, disabled=%v\n", *name, u.Role, u.Disabled)
		return nil
	case "bootstrap-token":
		v := fs.Arg(0)
		if v != "on" && v != "off" {
			return errors.New("usage: pgforge admin bootstrap-token -data DIR on|off")
		}
		return st.PutSetting(ctx, "bootstrap_token_disabled", fmt.Sprint(v == "off"), who)
	}
	return fmt.Errorf("unknown admin command %q", args[0])
}
