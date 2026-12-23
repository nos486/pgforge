package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/nos486/pgforge/internal/store"
)

// openStore opens the controller store. Sealed keys are opened with the
// passphrase from a file or $PGFORGE_UNSEAL_PASSPHRASE; without either it
// returns store.ErrSealed and the controller waits for an unseal request.
func openStore(dir, passFile string) (*store.Store, error) {
	if !store.Sealed(dir) {
		return store.Open(dir)
	}
	pass := os.Getenv("PGFORGE_UNSEAL_PASSPHRASE")
	if passFile != "" {
		p, err := readPassFile(passFile)
		if err != nil {
			return nil, err
		}
		pass = p
	}
	if pass == "" {
		return nil, store.ErrSealed
	}
	return store.OpenWithPassphrase(dir, pass)
}

// openStoreHere is openStore for a command that a person runs: it asks for the
// passphrase when nothing gives it.
func openStoreHere(dir, passFile string) (*store.Store, error) {
	st, err := openStore(dir, passFile)
	if !errors.Is(err, store.ErrSealed) {
		return st, err
	}
	fmt.Fprintf(os.Stderr, "The master key is sealed. Enter its passphrase (one line; or use -unseal-passphrase-file or $PGFORGE_UNSEAL_PASSPHRASE): ")
	pass, err := readPassLine(os.Stdin)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", store.ErrSealed, err)
	}
	return store.OpenWithPassphrase(dir, pass)
}

func readPassFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	return readPassLine(f)
}

// readPassLine reads one line; a passphrase never comes from a flag, so it
// stays out of the process list and the shell history.
// It reads no further than that line: the next question reads the next one.
func readPassLine(r io.Reader) (string, error) {
	var b []byte
	for one := make([]byte, 1); ; {
		n, err := r.Read(one)
		if n > 0 && one[0] == '\n' || errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", err
		}
		b = append(b, one[:n]...)
	}
	line := strings.TrimRight(string(b), "\r")
	if line == "" {
		return "", errors.New("empty passphrase")
	}
	return line, nil
}

func cmdKeys(args []string) error {
	if len(args) < 1 {
		return errors.New("usage: pgforge keys status|seal|change-passphrase -data DIR")
	}
	fs := flag.NewFlagSet("keys "+args[0], flag.ExitOnError)
	dir := fs.String("data", "/app/pgforge/data", "controller state directory")
	passFile := fs.String("passphrase-file", "", "file with the passphrase (default: one line on stdin)")
	oldFile := fs.String("old-passphrase-file", "", "change-passphrase: file with the current passphrase")
	fs.Parse(args[1:])
	defer keepOwner(*dir)()
	switch args[0] {
	case "status":
		if store.Sealed(*dir) {
			fmt.Println("sealed: " + filepath.Join(*dir, store.SealedFile) + " (the controller needs the passphrase at start)")
		} else {
			fmt.Println("not sealed: master.key is a plain file (0600); run `pgforge keys seal` to protect it with a passphrase")
		}
		return nil
	case "seal":
		pass, err := passphrase(*passFile, "new passphrase")
		if err != nil {
			return err
		}
		if err := store.Seal(*dir, pass); err != nil {
			return err
		}
		fmt.Println("sealed: master.key and signing.key are now in " + store.SealedFile + ".")
		fmt.Println("Start the controller with -unseal-passphrase-file, PGFORGE_UNSEAL_PASSPHRASE, or unseal it in the panel.")
		fmt.Println("Keep the passphrase safe: without it the stored secrets cannot be read.")
		return nil
	case "change-passphrase":
		if *oldFile == "" || *passFile == "" {
			return errors.New("change-passphrase needs -old-passphrase-file and -passphrase-file")
		}
		old, err := readPassFile(*oldFile)
		if err != nil {
			return err
		}
		next, err := readPassFile(*passFile)
		if err != nil {
			return err
		}
		if err := store.ChangePassphrase(*dir, old, next); err != nil {
			return err
		}
		fmt.Println("passphrase changed")
		return nil
	}
	return fmt.Errorf("unknown keys command %q", args[0])
}

func passphrase(file, what string) (string, error) {
	if file != "" {
		return readPassFile(file)
	}
	fmt.Fprintf(os.Stderr, "Reading the %s from stdin (one line). Tip: read -rs P && printf '%%s\\n' \"$P\" | pgforge keys ...\n", what)
	return readPassLine(os.Stdin)
}
