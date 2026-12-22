package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestGiveTreeChownsForeignFiles(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "ca"), 0o700); err != nil {
		t.Fatal(err)
	}
	f := filepath.Join(dir, "ca", "hostkeys.json")
	if err := os.WriteFile(f, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	var got []string
	rec := func(p string, uid, gid int) error { got = append(got, p); return nil }
	giveTree(dir, os.Getuid(), os.Getgid(), rec)
	if len(got) != 0 {
		t.Fatalf("files of the right owner were changed: %v", got)
	}
	giveTree(dir, os.Getuid()+1, os.Getgid(), rec)
	if !slices.Contains(got, f) || len(got) != 3 {
		t.Fatalf("changed %v", got)
	}
}
